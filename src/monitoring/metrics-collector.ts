/**
 * Performance Metrics Collection System
 * Collects and tracks performance metrics for queues, workers, Redis, database, and system resources
 * Provides comprehensive performance monitoring and analysis
 */

import { EventEmitter } from 'events';
import { logger, createComponentLogger } from '../utils/logger';
import type { Redis } from 'ioredis';
import type { Pool } from 'pg';
import type { Queue, Worker } from 'bullmq';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface PerformanceMetrics {
  timestamp: number;
  duration: number;
  operation: string;
  component: string;
  metadata: Record<string, any>;
  success: boolean;
  error?: string;
  tags?: Record<string, string>;
}

export interface MetricsWindow {
  start: number;
  end: number;
  metrics: PerformanceMetrics[];
}

export interface MetricsSummary {
  totalOperations: number;
  successfulOperations: number;
  failedOperations: number;
  successRate: number;
  averageDuration: number;
  minDuration: number;
  maxDuration: number;
  p50Duration: number;
  p95Duration: number;
  p99Duration: number;
  throughput: number; // operations per second
  errorRate: number;
  byComponent: Record<string, {
    total: number;
    success: number;
    fail: number;
    avgDuration: number;
    errorRate: number;
  }>;
  byOperation: Record<string, {
    total: number;
    success: number;
    fail: number;
    avgDuration: number;
    errorRate: number;
  }>;
}

export interface MetricsAggregation {
  timeRange: {
    start: number;
    end: number;
    duration: number;
  };
  interval: number; // aggregation interval in milliseconds
  summaries: MetricsSummary[];
}

export interface MetricsCollectorConfig {
  enableMetrics: boolean;
  retentionPeriod: number; // milliseconds
  aggregationInterval: number; // milliseconds
  slowOperationThreshold: number; // milliseconds
  errorRateThreshold: number; // 0.0 to 1.0
  samplingRate: number; // 0.0 to 1.0
  enableDistributedTracing: boolean;
  enableAutoCleanup: boolean;
  maxMemoryUsage: number; // bytes
}

export interface PerformanceCounter {
  count: number;
  totalDuration: number;
  errors: number;
  lastReset: number;
  minDuration: number;
  maxDuration: number;
  durations: number[];
}

// =============================================================================
// Constants and Configuration
// =============================================================================

const DEFAULT_METRICS_COLLECTOR_CONFIG: MetricsCollectorConfig = {
  enableMetrics: true,
  retentionPeriod: 86400000, // 24 hours
  aggregationInterval: 60000, // 1 minute
  slowOperationThreshold: 1000, // 1 second
  errorRateThreshold: 0.05, // 5%
  samplingRate: 1.0, // 100% sampling
  enableDistributedTracing: true,
  enableAutoCleanup: true,
  maxMemoryUsage: 100 * 1024 * 1024, // 100MB
};

// =============================================================================
// Performance Metrics Collector Class
// =============================================================================

export class PerformanceMetricsCollector extends EventEmitter {
  private config: MetricsCollectorConfig;
  private redis: Redis | null = null;
  private database: Pool | null = null;
  private queues: Map<string, Queue> = new Map();
  private workers: Map<string, Worker> = new Map();
  private metrics: PerformanceMetrics[] = [];
  private metricsWindows: Map<string, MetricsWindow> = new Map();
  private performanceCounters: Map<string, PerformanceCounter> = new Map();
  private cleanupInterval?: NodeJS.Timeout;
  private aggregationInterval?: NodeJS.Timeout;
  private logger = createComponentLogger('metrics-collector');

  constructor(config: Partial<MetricsCollectorConfig> = {}) {
    super();
    this.config = { ...DEFAULT_METRICS_COLLECTOR_CONFIG, ...config };
    this.logger.info('Performance Metrics Collector initialized', {
      config: this.config,
    });
  }

  // =============================================================================
  // Initialization Methods
  // =============================================================================

  /**
   * Initialize the metrics collector with dependencies
   */
  initialize(redis: Redis, database: Pool, queues: Queue[], workers: Worker[]): void {
    this.redis = redis;
    this.database = database;

    // Store queues and workers
    queues.forEach(queue => {
      this.queues.set(queue.name, queue);
      this.setupQueueMetrics(queue);
    });

    workers.forEach(worker => {
      const workerName = worker.name || 'unknown';
      this.workers.set(workerName, worker);
      this.setupWorkerMetrics(worker, workerName);
    });

    // Setup auto-cleanup if enabled
    if (this.config.enableAutoCleanup) {
      this.startAutoCleanup();
    }

    // Setup aggregation if interval is set
    if (this.config.aggregationInterval > 0) {
      this.startAggregation();
    }

    this.logger.info('Performance Metrics Collector dependencies initialized', {
      queues: queues.length,
      workers: workers.length,
    });
  }

  /**
   * Setup queue metrics collection
   */
  private setupQueueMetrics(queue: Queue): void {
    // Track queue events for performance metrics
    queue.on('waiting', (jobId) => {
      this.recordQueueMetric(queue.name, 'job_waiting', { jobId });
    });

    queue.on('active' as any, (job: any) => {
      this.recordQueueMetric(queue.name, 'job_active', {
        jobId: job.id,
        timestamp: Date.now()
      });
      job['startProcessing'] = Date.now();
    });

    queue.on('completed' as any, (job: any) => {
      const startProcessing = job['startProcessing'];
      const duration = startProcessing ? Date.now() - startProcessing : 0;

      this.recordQueueMetric(queue.name, 'job_completed', {
        jobId: job.id,
        duration
      });

      this.recordPerformance({
        operation: 'job_completed',
        component: 'queue',
        metadata: {
          queueName: queue.name,
          jobId: job.id,
          duration
        },
        success: true,
        duration,
        tags: { queueName: queue.name },
      });
    });

    queue.on('failed' as any, (job: any, error: any) => {
      const startProcessing = job['startProcessing'];
      const duration = startProcessing ? Date.now() - startProcessing : 0;

      this.recordQueueMetric(queue.name, 'job_failed', {
        jobId: job.id,
        duration,
        error: error.message
      });

      this.recordPerformance({
        operation: 'job_failed',
        component: 'queue',
        metadata: {
          queueName: queue.name,
          jobId: job.id,
          duration,
          error: error.message
        },
        success: false,
        duration,
        error: error.message,
        tags: { queueName: queue.name },
      });
    });
  }

  /**
   * Setup worker metrics collection
   */
  private setupWorkerMetrics(worker: Worker, workerName: string): void {
    worker.on('active', (job) => {
      this.recordPerformance({
        operation: 'worker_start',
        component: 'worker',
        duration: 0, // Add missing duration property
        metadata: {
          workerName,
          jobId: job.id,
          timestamp: Date.now()
        },
        success: true,
        tags: { workerName },
      } as any);
    });

    worker.on('completed', (job) => {
      this.recordPerformance({
        operation: 'worker_complete',
        component: 'worker',
        duration: 0, // Add missing duration property
        metadata: {
          workerName,
          jobId: job.id
        },
        success: true,
        tags: { workerName },
      } as any);
    });

    worker.on('failed', (job, error) => {
      this.recordPerformance({
        operation: 'worker_failed',
        component: 'worker',
        duration: 0, // Add missing duration property
        metadata: {
          workerName,
          jobId: job.id,
          error: error?.message || String(error)
        },
        success: false,
        error: error?.message || String(error),
        tags: { workerName },
      } as any);
    });

    worker.on('error', (error) => {
      this.recordPerformance({
        operation: 'worker_error',
        component: 'worker',
        duration: 0, // Add missing duration
        metadata: {
          workerName,
          error: error?.message || String(error)
        },
        success: false,
        error: error?.message || String(error),
        tags: { workerName },
      } as any);
    });
  }

  // =============================================================================
  // Metrics Collection Methods
  // =============================================================================

  /**
   * Record a performance metric
   */
  public recordPerformance(metric: Omit<PerformanceMetrics, 'timestamp'>): void {
    if (!this.config.enableMetrics) {
      return;
    }

    // Apply sampling if enabled
    if (this.config.samplingRate < 1.0 && Math.random() > this.config.samplingRate) {
      return;
    }

    const fullMetric: PerformanceMetrics = {
      timestamp: Date.now(),
      duration: metric.duration || 0,
      ...metric,
    };

    this.metrics.push(fullMetric);

    // Update performance counter
    this.updatePerformanceCounter(fullMetric);

    // Check for slow operations
    if (metric.duration > this.config.slowOperationThreshold && metric.success) {
      this.logger.warn('Slow operation detected', {
        operation: metric.operation,
        component: metric.component,
        duration: metric.duration,
        threshold: this.config.slowOperationThreshold,
      });
    }

    // Check for error rate
    const errorRate = this.calculateErrorRate();
    if (errorRate > this.config.errorRateThreshold) {
      this.logger.warn('High error rate detected', {
        errorRate: (errorRate * 100).toFixed(2) + '%',
        threshold: (this.config.errorRateThreshold * 100).toFixed(2) + '%',
      });
    }

    // Add to metrics windows
    this.addToMetricsWindows(fullMetric);

    // Emit event
    this.emit('metric-recorded', fullMetric);

    this.logger.debug('Performance metric recorded', {
      operation: metric.operation,
      component: metric.component,
      success: metric.success,
      duration: metric.duration,
    });
  }

  /**
   * Record a specific queue metric
   */
  private recordQueueMetric(queueName: string, operation: string, metadata: Record<string, any>): void {
    this.recordPerformance({
      operation: `queue_${operation}`,
      component: 'queue',
      duration: 0, // Add missing duration
      metadata: { queueName, ...metadata },
      success: true,
      tags: { queueName },
    } as any);
  }

  /**
   * Record a Redis operation
   */
  public recordRedisOperation(operation: string, duration: number, success: boolean, error?: string): void {
    this.recordPerformance({
      operation: `redis_${operation}`,
      component: 'redis',
      metadata: { operation },
      success,
      duration,
      error,
      tags: { operation },
    });
  }

  /**
   * Record a database operation
   */
  public recordDatabaseOperation(operation: string, table: string, duration: number, success: boolean, error?: string): void {
    this.recordPerformance({
      operation: `db_${operation}`,
      component: 'database',
      metadata: { operation, table },
      success,
      duration,
      error,
      tags: { operation, table },
    });
  }

  /**
   * Record an HTTP operation
   */
  public recordHttpOperation(method: string, url: string, duration: number, statusCode: number, success: boolean, error?: string): void {
    this.recordPerformance({
      operation: 'http_request',
      component: 'http',
      metadata: { method, url, statusCode },
      success,
      duration,
      error,
      tags: { method, statusCode: statusCode.toString() },
    });
  }

  /**
   * Record a custom operation
   */
  public recordCustomOperation(operation: string, component: string, duration: number, success: boolean, metadata?: Record<string, any>, error?: string): void {
    this.recordPerformance({
      operation,
      component,
      metadata: metadata || {},
      success,
      duration,
      error,
    });
  }

  // =============================================================================
  // Performance Counter Management
  // =============================================================================

  /**
   * Update performance counter
   */
  private updatePerformanceCounter(metric: PerformanceMetrics): void {
    const key = `${metric.component}_${metric.operation}`;
    let counter = this.performanceCounters.get(key);

    if (!counter) {
      counter = {
        count: 0,
        totalDuration: 0,
        errors: 0,
        lastReset: Date.now(),
        minDuration: Infinity,
        maxDuration: 0,
        durations: [],
      };
      this.performanceCounters.set(key, counter);
    }

    counter.count++;
    counter.totalDuration += metric.duration;
    counter.durations.push(metric.duration);

    if (metric.duration < counter.minDuration) {
      counter.minDuration = metric.duration;
    }
    if (metric.duration > counter.maxDuration) {
      counter.maxDuration = metric.duration;
    }

    if (!metric.success) {
      counter.errors++;
    }

    // Keep only recent durations to avoid memory issues
    if (counter.durations.length > 1000) {
      counter.durations = counter.durations.slice(-1000);
    }
  }

  /**
   * Reset performance counter
   */
  public resetPerformanceCounter(component?: string, operation?: string): void {
    const keys = this.performanceCounters.keys();

    for (const key of keys) {
      if (!component || key.startsWith(component)) {
        if (!operation || key.endsWith(operation)) {
          this.performanceCounters.delete(key);
        }
      }
    }

    this.logger.info('Performance counters reset', {
      component,
      operation,
      remainingCounters: this.performanceCounters.size
    });
  }

  /**
   * Get performance counter
   */
  public getPerformanceCounter(component?: string, operation?: string): PerformanceCounter[] {
    const counters: PerformanceCounter[] = [];

    for (const [key, counter] of this.performanceCounters.entries()) {
      if (!component || key.startsWith(component)) {
        if (!operation || key.endsWith(operation)) {
          counters.push({ ...counter } as any); // Remove operation property
        }
      }
    }

    return counters;
  }

  // =============================================================================
  // Metrics Window Management
  // =============================================================================

  /**
   * Add metric to appropriate windows
   */
  private addToMetricsWindows(metric: PerformanceMetrics): void {
    const now = Date.now();
    const windowKeys = ['1m', '5m', '15m', '1h']; // Different time windows

    for (const windowKey of windowKeys) {
      const windowStart = this.getWindowStart(now, windowKey);
      const windowEnd = windowStart + this.getWindowDuration(windowKey);
      const windowId = `${windowKey}_${windowStart}`;

      let window = this.metricsWindows.get(windowId);
      if (!window) {
        window = {
          start: windowStart,
          end: windowEnd,
          metrics: [],
        };
        this.metricsWindows.set(windowId, window);
      }

      window.metrics.push(metric);
    }

    // Clean up old windows
    this.cleanupOldWindows();
  }

  /**
   * Get window start time
   */
  private getWindowStart(timestamp: number, windowKey: string): number {
    const duration = this.getWindowDuration(windowKey);
    return Math.floor(timestamp / duration) * duration;
  }

  /**
   * Get window duration
   */
  private getWindowDuration(windowKey: string): number {
    switch (windowKey) {
      case '1m': return 60000;
      case '5m': return 300000;
      case '15m': return 900000;
      case '1h': return 3600000;
      default: return 60000;
    }
  }

  /**
   * Clean up old windows
   */
  private cleanupOldWindows(): void {
    const cutoffTime = Date.now() - this.config.retentionPeriod;

    for (const [windowId, window] of this.metricsWindows.entries()) {
      if (window.end < cutoffTime) {
        this.metricsWindows.delete(windowId);
      }
    }
  }

  /**
   * Get metrics window
   */
  public getMetricsWindow(windowKey: string, limit = 10): MetricsWindow[] {
    const windows: MetricsWindow[] = [];
    const duration = this.getWindowDuration(windowKey);
    const now = Date.now();
    const cutoff = now - (limit * duration);

    for (const [windowId, window] of this.metricsWindows.entries()) {
      if (window.start >= cutoff && window.end <= now) {
        windows.push(window);
      }
    }

    return windows.sort((a, b) => b.start - a.start);
  }

  // =============================================================================
  // Metrics Analysis Methods
  // =============================================================================

  /**
   * Calculate error rate
   */
  private calculateErrorRate(): number {
    const recentMetrics = this.metrics.slice(-1000); // Last 1000 metrics
    if (recentMetrics.length === 0) return 0;

    const failedCount = recentMetrics.filter(m => !m.success).length;
    return failedCount / recentMetrics.length;
  }

  /**
   * Get metrics summary for a time range
   */
  public getMetricsSummary(
    startTime?: number,
    endTime?: number,
    component?: string,
    operation?: string
  ): MetricsSummary | null {
    const start = startTime || Date.now() - 3600000; // Default: last hour
    const end = endTime || Date.now();

    let metrics = this.metrics.filter(m =>
      m.timestamp >= start &&
      m.timestamp <= end
    );

    // Filter by component and operation
    if (component) {
      metrics = metrics.filter(m => m.component === component);
    }
    if (operation) {
      metrics = metrics.filter(m => m.operation === operation);
    }

    if (metrics.length === 0) {
      return null;
    }

    return this.calculateMetricsSummary(metrics);
  }

  /**
   * Calculate metrics summary from raw metrics
   */
  private calculateMetricsSummary(metrics: PerformanceMetrics[]): MetricsSummary {
    const totalOperations = metrics.length;
    const successfulOperations = metrics.filter(m => m.success).length;
    const failedOperations = totalOperations - successfulOperations;
    const successRate = totalOperations > 0 ? successfulOperations / totalOperations : 0;

    const durations = metrics.map(m => m.duration).filter(d => d > 0);
    const averageDuration = durations.length > 0 ? durations.reduce((a, b) => a + b, 0) / durations.length : 0;
    const minDuration = Math.min(...durations);
    const maxDuration = Math.max(...durations);

    // Calculate percentiles
    const sortedDurations = [...durations].sort((a, b) => a - b);
    const p50Duration = this.calculatePercentile(sortedDurations, 50);
    const p95Duration = this.calculatePercentile(sortedDurations, 95);
    const p99Duration = this.calculatePercentile(sortedDurations, 99);

    // Calculate throughput (operations per second)
    const timeRange = Math.max(...metrics.map(m => m.timestamp)) - Math.min(...metrics.map(m => m.timestamp));
    const throughput = timeRange > 0 ? totalOperations / (timeRange / 1000) : 0;

    // Group by component
    const byComponent: MetricsSummary['byComponent'] = {};
    for (const metric of metrics) {
      const comp = metric.component;
      if (!byComponent[comp]) {
        byComponent[comp] = {
          total: 0,
          success: 0,
          fail: 0,
          avgDuration: 0,
          errorRate: 0,
        };
      }
      byComponent[comp].total++;
      if (metric.success) {
        byComponent[comp].success++;
      } else {
        byComponent[comp].fail++;
      }
      byComponent[comp].avgDuration += metric.duration;
    }

    // Calculate component averages
    for (const comp of Object.keys(byComponent)) {
      const compData = byComponent[comp];
      compData.avgDuration = compData.total > 0 ? compData.avgDuration / compData.total : 0;
      compData.errorRate = compData.total > 0 ? compData.fail / compData.total : 0;
    }

    // Group by operation
    const byOperation: MetricsSummary['byOperation'] = {};
    for (const metric of metrics) {
      const op = metric.operation;
      if (!byOperation[op]) {
        byOperation[op] = {
          total: 0,
          success: 0,
          fail: 0,
          avgDuration: 0,
          errorRate: 0,
        };
      }
      byOperation[op].total++;
      if (metric.success) {
        byOperation[op].success++;
      } else {
        byOperation[op].fail++;
      }
      byOperation[op].avgDuration += metric.duration;
    }

    // Calculate operation averages
    for (const op of Object.keys(byOperation)) {
      const opData = byOperation[op];
      opData.avgDuration = opData.total > 0 ? opData.avgDuration / opData.total : 0;
      opData.errorRate = opData.total > 0 ? opData.fail / opData.total : 0;
    }

    return {
      totalOperations,
      successfulOperations,
      failedOperations,
      successRate,
      averageDuration,
      minDuration,
      maxDuration,
      p50Duration,
      p95Duration,
      p99Duration,
      throughput,
      errorRate: failedOperations / totalOperations,
      byComponent,
      byOperation,
    };
  }

  /**
   * Calculate percentile
   */
  private calculatePercentile(sortedValues: number[], percentile: number): number {
    if (sortedValues.length === 0) return 0;

    const index = Math.ceil((percentile / 100) * sortedValues.length) - 1;
    return sortedValues[Math.max(0, Math.min(index, sortedValues.length - 1))];
  }

  /**
   * Get aggregated metrics
   */
  public getAggregatedMetrics(interval: number = 300000): MetricsAggregation {
    const now = Date.now();
    const startTime = now - this.config.retentionPeriod;
    const endTime = now;

    const summaries: MetricsSummary[] = [];
    let current = startTime;

    while (current < endTime) {
      const windowEnd = Math.min(current + interval, endTime);
      const summary = this.getMetricsSummary(current, windowEnd);

      if (summary) {
        summaries.push(summary);
      }

      current = windowEnd;
    }

    return {
      timeRange: {
        start: startTime,
        end: endTime,
        duration: endTime - startTime,
      },
      interval,
      summaries,
    };
  }

  // =============================================================================
  // Auto-Cleanup Methods
  // =============================================================================

  /**
   * Start auto-cleanup
   */
  private startAutoCleanup(): void {
    this.cleanupInterval = setInterval(() => {
      this.performAutoCleanup();
    }, 300000); // Run every 5 minutes
  }

  /**
   * Perform auto-cleanup
   */
  private performAutoCleanup(): void {
    const memoryUsage = process.memoryUsage();
    const memoryThreshold = this.config.maxMemoryUsage;

    if (memoryUsage.heapUsed > memoryThreshold) {
      this.logger.warn('Memory usage threshold exceeded, performing cleanup', {
        memoryUsed: memoryUsage.heapUsed,
        threshold: memoryThreshold,
      });

      // Remove oldest metrics
      const targetMetricsCount = Math.floor(this.metrics.length * 0.8); // Keep 80%
      if (this.metrics.length > targetMetricsCount) {
        this.metrics = this.metrics.slice(-targetMetricsCount);
      }

      // Clean up old windows
      this.cleanupOldWindows();

      this.logger.info('Auto-cleanup completed', {
        remainingMetrics: this.metrics.length,
        remainingWindows: this.metricsWindows.size,
      });
    }
  }

  /**
   * Start aggregation
   */
  private startAggregation(): void {
    this.aggregationInterval = setInterval(() => {
      this.aggregateMetrics();
    }, this.config.aggregationInterval);
  }

  /**
   * Aggregate metrics
   */
  private aggregateMetrics(): void {
    const summary = this.getMetricsSummary();
    if (summary) {
      this.emit('metrics-aggregated', {
        timestamp: Date.now(),
        summary,
      });
    }
  }

  // =============================================================================
  // Utility Methods
  // =============================================================================

  /**
   * Get current metrics count
   */
  public getMetricsCount(): number {
    return this.metrics.length;
  }

  /**
   * Get memory usage
   */
  public getMemoryUsage(): { heapUsed: number; heapTotal: number; rss: number } {
    const memoryUsage = process.memoryUsage();
    return {
      heapUsed: memoryUsage.heapUsed,
      heapTotal: memoryUsage.heapTotal,
      rss: memoryUsage.rss,
    };
  }

  /**
   * Export metrics
   */
  public exportMetrics(format: 'json' | 'csv' = 'json'): string {
    const data = {
      metrics: this.metrics,
      config: this.config,
      timestamp: Date.now(),
      memoryUsage: this.getMemoryUsage(),
      metricsCount: this.metrics.length,
    };

    if (format === 'csv') {
      return this.exportToCSV();
    }

    return JSON.stringify(data, null, 2);
  }

  /**
   * Export metrics to CSV
   */
  private exportToCSV(): string {
    const headers = [
      'timestamp',
      'operation',
      'component',
      'duration',
      'success',
      'error',
    ];

    const rows = this.metrics.map(metric => [
      metric.timestamp,
      metric.operation,
      metric.component,
      metric.duration,
      metric.success ? 'true' : 'false',
      metric.error || '',
    ]);

    return [headers, ...rows].map(row => row.join(',')).join('\n');
  }

  /**
   * Get system performance statistics
   */
  public getPerformanceStats(): {
    metricsCount: number;
    memoryUsage: { heapUsed: number; heapTotal: number; rss: number };
    uptime: number;
    errorRate: number;
    averageDuration: number;
    maxDuration: number;
    activeCounters: number;
  } {
    const recentMetrics = this.metrics.slice(-1000); // Last 1000 metrics
    const durations = recentMetrics.map(m => m.duration).filter(d => d > 0);
    const averageDuration = durations.length > 0 ? durations.reduce((a, b) => a + b, 0) / durations.length : 0;
    const maxDuration = durations.length > 0 ? Math.max(...durations) : 0;
    const errorRate = this.calculateErrorRate();

    return {
      metricsCount: this.metrics.length,
      memoryUsage: this.getMemoryUsage(),
      uptime: process.uptime(),
      errorRate,
      averageDuration,
      maxDuration,
      activeCounters: this.performanceCounters.size,
    };
  }

  // =============================================================================
  // Cleanup Methods
  // =============================================================================

  /**
   * Cleanup all resources
   */
  public cleanup(): void {
    if (this.cleanupInterval) {
      clearInterval(this.cleanupInterval);
      this.cleanupInterval = undefined;
    }

    if (this.aggregationInterval) {
      clearInterval(this.aggregationInterval);
      this.aggregationInterval = undefined;
    }

    this.metrics = [];
    this.metricsWindows.clear();
    this.performanceCounters.clear();
    this.queues.clear();
    this.workers.clear();

    this.logger.info('Performance Metrics Collector cleaned up');
  }
}

// =============================================================================
// Export
// =============================================================================

export { PerformanceMetricsCollector as default };
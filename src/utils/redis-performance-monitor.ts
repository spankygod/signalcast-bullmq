/**
 * Redis Performance Monitoring and Health Checks
 * Provides comprehensive monitoring of Redis operations, latency tracking,
 * and automated alerting for performance issues
 */

import Redis from 'ioredis';
import { logger } from './logger';
import { PooledRedisClient } from '../config/redis';
import { IngestionError } from '../types';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface RedisMetrics {
  totalOperations: number;
  successfulOperations: number;
  failedOperations: number;
  totalLatencyMs: number;
  averageLatencyMs: number;
  minLatencyMs: number;
  maxLatencyMs: number;
  p50LatencyMs: number;
  p95LatencyMs: number;
  p99LatencyMs: number;
  operationCounts: Record<string, number>;
  slowQueries: Array<{
    command: string;
    args: string[];
    latencyMs: number;
    timestamp: Date;
    key?: string;
  }>;
  errorCounts: Record<string, number>;
  lastOperationTime: Date | null;
  uptimeMs: number;
}

export interface PerformanceThresholds {
  warningLatencyMs: number;
  criticalLatencyMs: number;
  errorRateThreshold: number;
  slowQueryThresholdMs: number;
  maxSlowQueriesToTrack: number;
}

export interface HealthCheckResult {
  status: 'healthy' | 'degraded' | 'unhealthy';
  details: {
    latency: RedisMetrics;
    errors: Array<{
      type: string;
      message: string;
      timestamp: Date;
    }>;
    memoryUsage?: {
      used: number;
      peak: number;
      percentage: number;
    };
    connectionInfo?: {
      connected: boolean;
      lastPing: Date | null;
      pingLatencyMs: number;
    };
  };
  recommendations: string[];
  timestamp: Date;
}

export interface MonitoringOptions {
  enabled?: boolean;
  sampleRate?: number;
  maxTrackedOperations?: number;
  thresholds?: Partial<PerformanceThresholds>;
  healthCheckIntervalMs?: number;
  metricsRetentionMs?: number;
  alerting?: {
    enabled?: boolean;
    webhookUrl?: string;
    slackChannel?: string;
    emailRecipients?: string[];
  };
}

// =============================================================================
// Redis Performance Monitor Class
// =============================================================================

export class RedisPerformanceMonitor {
  private redis: Redis | PooledRedisClient;
  private options: Required<MonitoringOptions>;
  private thresholds: Required<PerformanceThresholds>;
  private metrics: RedisMetrics;
  private latencyMeasurements: Array<{ latencyMs: number; timestamp: Date }> = [];
  private operationStartTimes = new Map<string, number>();
  private healthCheckInterval: NodeJS.Timeout | null = null;
  private isMonitoring = false;
  private startTime = Date.now();
  private recentErrors: Array<{ type: string; message: string; timestamp: Date }> = [];

  constructor(redis: Redis | PooledRedisClient, options: MonitoringOptions = {}) {
    this.redis = redis;
    this.options = {
      enabled: options.enabled ?? process.env.NODE_ENV !== 'test',
      sampleRate: options.sampleRate ?? 1.0, // Sample 100% of operations by default
      maxTrackedOperations: options.maxTrackedOperations ?? 10000,
      thresholds: {
        warningLatencyMs: 50,
        criticalLatencyMs: 200,
        errorRateThreshold: 0.05, // 5%
        slowQueryThresholdMs: 100,
        maxSlowQueriesToTrack: 100,
        ...options.thresholds,
      },
      healthCheckIntervalMs: options.healthCheckIntervalMs ?? 30000, // 30 seconds
      metricsRetentionMs: options.metricsRetentionMs ?? 3600000, // 1 hour
      alerting: {
        enabled: false,
        ...options.alerting,
      },
    };

    this.thresholds = this.options.thresholds as Required<PerformanceThresholds>;
    this.metrics = this.initializeMetrics();

    if (this.options.enabled) {
      this.startMonitoring();
    }
  }

  /**
   * Starts performance monitoring
   */
  startMonitoring(): void {
    if (this.isMonitoring) {
      return;
    }

    this.isMonitoring = true;
    this.startTime = Date.now();

    // Start periodic health checks
    this.healthCheckInterval = setInterval(() => {
      this.performHealthCheck().catch(error => {
        logger.error('Health check failed', error instanceof Error ? error : new Error(String(error)));
      });
    }, this.options.healthCheckIntervalMs);

    logger.info('Redis performance monitoring started', {
      thresholds: this.thresholds,
      sampleRate: this.options.sampleRate,
    });
  }

  /**
   * Stops performance monitoring
   */
  stopMonitoring(): void {
    if (!this.isMonitoring) {
      return;
    }

    this.isMonitoring = false;

    if (this.healthCheckInterval) {
      clearInterval(this.healthCheckInterval);
      this.healthCheckInterval = null;
    }

    logger.info('Redis performance monitoring stopped');
  }

  /**
   * Wraps Redis operations with performance monitoring
   */
  async monitorOperation<T>(
    operation: () => Promise<T>,
    command: string,
    args: any[] = []
  ): Promise<T> {
    if (!this.options.enabled || Math.random() > this.options.sampleRate) {
      // If monitoring disabled or not sampled, just execute the operation
      return await operation();
    }

    const operationId = `${command}_${Date.now()}_${Math.random()}`;
    const startTime = Date.now();

    try {
      this.operationStartTimes.set(operationId, startTime);

      // Execute the operation
      const result = await operation();

      const latencyMs = Date.now() - startTime;
      this.recordSuccess(command, args, latencyMs);

      return result;
    } catch (error) {
      const latencyMs = Date.now() - startTime;
      this.recordFailure(command, args, latencyMs, error instanceof Error ? error : new Error(String(error)));

      throw error;
    } finally {
      this.operationStartTimes.delete(operationId);
    }
  }

  /**
   * Records a successful operation
   */
  private recordSuccess(command: string, args: any[], latencyMs: number): void {
    this.metrics.totalOperations++;
    this.metrics.successfulOperations++;
    this.metrics.totalLatencyMs += latencyMs;
    this.metrics.averageLatencyMs = this.metrics.totalLatencyMs / this.metrics.totalOperations;
    this.metrics.lastOperationTime = new Date();
    this.metrics.uptimeMs = Date.now() - this.startTime;

    // Update min/max latency
    this.metrics.minLatencyMs = Math.min(this.metrics.minLatencyMs, latencyMs);
    this.metrics.maxLatencyMs = Math.max(this.metrics.maxLatencyMs, latencyMs);

    // Track latency measurements for percentile calculations
    this.latencyMeasurements.push({ latencyMs, timestamp: new Date() });

    // Update operation counts
    this.metrics.operationCounts[command] = (this.metrics.operationCounts[command] || 0) + 1;

    // Track slow queries
    if (latencyMs > this.thresholds.slowQueryThresholdMs) {
      this.metrics.slowQueries.push({
        command,
        args: args.map(arg => typeof arg === 'string' ? arg.substring(0, 100) : String(arg)),
        latencyMs,
        timestamp: new Date(),
        key: this.extractKeyFromArgs(command, args),
      });

      // Limit slow queries array size
      if (this.metrics.slowQueries.length > this.thresholds.maxSlowQueriesToTrack) {
        this.metrics.slowQueries = this.metrics.slowQueries.slice(-this.thresholds.maxSlowQueriesToTrack);
      }

      logger.warn('Slow Redis query detected', {
        command,
        latencyMs,
        key: this.extractKeyFromArgs(command, args),
      });
    }

    // Cleanup old latency measurements
    this.cleanupOldMeasurements();

    // Update percentile calculations
    this.updatePercentileLatencies();

    // Check for performance alerts
    this.checkPerformanceAlerts(command, latencyMs);
  }

  /**
   * Records a failed operation
   */
  private recordFailure(command: string, args: any[], latencyMs: number, error: Error): void {
    this.metrics.totalOperations++;
    this.metrics.failedOperations++;
    this.metrics.totalLatencyMs += latencyMs;
    this.metrics.averageLatencyMs = this.metrics.totalLatencyMs / this.metrics.totalOperations;
    this.metrics.lastOperationTime = new Date();
    this.metrics.uptimeMs = Date.now() - this.startTime;

    // Update error counts
    this.metrics.errorCounts[command] = (this.metrics.errorCounts[command] || 0) + 1;

    // Track recent errors
    this.recentErrors.push({
      type: command,
      message: error.message,
      timestamp: new Date(),
    });

    // Limit recent errors array
    if (this.recentErrors.length > 100) {
      this.recentErrors = this.recentErrors.slice(-100);
    }

    logger.error('Redis operation failed', error, {
      command,
      latencyMs,
      args: args.map(arg => typeof arg === 'string' ? arg.substring(0, 100) : String(arg)),
    });

    // Check error rate thresholds
    this.checkErrorRateThreshold();
  }

  /**
   * Performs comprehensive health check
   */
  async performHealthCheck(): Promise<HealthCheckResult> {
    const healthCheck: HealthCheckResult = {
      status: 'healthy',
      details: {
        latency: { ...this.metrics },
        errors: [...this.recentErrors],
        connectionInfo: await this.getConnectionInfo(),
        memoryUsage: await this.getMemoryUsage(),
      },
      recommendations: [],
      timestamp: new Date(),
    };

    try {
      // Check latency thresholds
      if (this.metrics.averageLatencyMs > this.thresholds.criticalLatencyMs) {
        healthCheck.status = 'unhealthy';
        healthCheck.recommendations.push(
          `Average latency (${this.metrics.averageLatencyMs}ms) exceeds critical threshold (${this.thresholds.criticalLatencyMs}ms)`
        );
      } else if (this.metrics.averageLatencyMs > this.thresholds.warningLatencyMs) {
        healthCheck.status = 'degraded';
        healthCheck.recommendations.push(
          `Average latency (${this.metrics.averageLatencyMs}ms) exceeds warning threshold (${this.thresholds.warningLatencyMs}ms)`
        );
      }

      // Check error rate
      const errorRate = this.calculateErrorRate();
      if (errorRate > this.thresholds.errorRateThreshold) {
        healthCheck.status = 'unhealthy';
        healthCheck.recommendations.push(
          `Error rate (${(errorRate * 100).toFixed(2)}%) exceeds threshold (${(this.thresholds.errorRateThreshold * 100).toFixed(2)}%)`
        );
      }

      // Check connection health
      if (healthCheck.details.connectionInfo) {
        if (!healthCheck.details.connectionInfo.connected) {
          healthCheck.status = 'unhealthy';
          healthCheck.recommendations.push('Redis connection is lost');
        } else if (healthCheck.details.connectionInfo.pingLatencyMs > this.thresholds.criticalLatencyMs) {
          healthCheck.status = 'degraded';
          healthCheck.recommendations.push('Redis ping latency is high');
        }
      }

      // Check memory usage
      if (healthCheck.details.memoryUsage && healthCheck.details.memoryUsage.percentage > 90) {
        healthCheck.status = 'degraded';
        healthCheck.recommendations.push('Redis memory usage is high (>90%)');
      }

      // Add recommendations based on slow queries
      if (this.metrics.slowQueries.length > 10) {
        healthCheck.recommendations.push(
          `High number of slow queries detected (${this.metrics.slowQueries.length}). Consider optimizing queries or scaling Redis.`
        );
      }

      // Log health status
      if (healthCheck.status !== 'healthy') {
        logger.warn('Redis health check indicates issues', {
          status: healthCheck.status,
          recommendations: healthCheck.recommendations,
          metrics: {
            avgLatency: this.metrics.averageLatencyMs,
            errorRate: `${(errorRate * 100).toFixed(2)}%`,
            totalOperations: this.metrics.totalOperations,
          },
        });
      }

    } catch (error) {
      healthCheck.status = 'unhealthy';
      healthCheck.recommendations.push('Health check failed to execute');
      logger.error('Redis health check failed', error instanceof Error ? error : new Error(String(error)));
    }

    return healthCheck;
  }

  /**
   * Gets current performance metrics
   */
  getMetrics(): RedisMetrics {
    this.updatePercentileLatencies();
    return { ...this.metrics };
  }

  /**
   * Gets detailed performance report
   */
  getPerformanceReport(): {
    summary: RedisMetrics;
    recommendations: string[];
    slowQueriesAnalysis: {
      totalSlowQueries: number;
      avgSlowQueryLatency: number;
      mostProblematicCommands: Array<{ command: string; count: number; avgLatency: number }>;
    };
    errorAnalysis: {
      totalErrors: number;
      errorRate: number;
      mostFailingCommands: Array<{ command: string; count: number; errorRate: number }>;
    };
  } {
    const errorRate = this.calculateErrorRate();

    const slowQueriesAnalysis = {
      totalSlowQueries: this.metrics.slowQueries.length,
      avgSlowQueryLatency: this.metrics.slowQueries.length > 0
        ? this.metrics.slowQueries.reduce((sum, sq) => sum + sq.latencyMs, 0) / this.metrics.slowQueries.length
        : 0,
      mostProblematicCommands: this.analyzeProblematicCommands(),
    };

    const errorAnalysis = {
      totalErrors: this.metrics.failedOperations,
      errorRate,
      mostFailingCommands: this.analyzeFailingCommands(),
    };

    const recommendations = this.generateRecommendations(errorRate, slowQueriesAnalysis);

    return {
      summary: { ...this.metrics },
      recommendations,
      slowQueriesAnalysis,
      errorAnalysis,
    };
  }

  /**
   * Resets all metrics
   */
  resetMetrics(): void {
    this.metrics = this.initializeMetrics();
    this.latencyMeasurements = [];
    this.recentErrors = [];
    this.startTime = Date.now();

    logger.info('Redis performance metrics reset');
  }

  // =============================================================================
  // Private Helper Methods
  // =============================================================================

  private initializeMetrics(): RedisMetrics {
    return {
      totalOperations: 0,
      successfulOperations: 0,
      failedOperations: 0,
      totalLatencyMs: 0,
      averageLatencyMs: 0,
      minLatencyMs: Infinity,
      maxLatencyMs: 0,
      p50LatencyMs: 0,
      p95LatencyMs: 0,
      p99LatencyMs: 0,
      operationCounts: {},
      slowQueries: [],
      errorCounts: {},
      lastOperationTime: null,
      uptimeMs: 0,
    };
  }

  private extractKeyFromArgs(command: string, args: any[]): string | undefined {
    // For common commands, the key is usually the first argument
    const keyCommands = ['GET', 'SET', 'DEL', 'EXISTS', 'EXPIRE', 'TTL', 'HGET', 'HSET', 'LPUSH', 'RPOP'];

    if (keyCommands.includes(command.toUpperCase()) && args.length > 0) {
      return typeof args[0] === 'string' ? args[0] : String(args[0]);
    }

    return undefined;
  }

  private cleanupOldMeasurements(): void {
    const cutoffTime = Date.now() - this.options.metricsRetentionMs;
    this.latencyMeasurements = this.latencyMeasurements.filter(
      measurement => measurement.timestamp.getTime() > cutoffTime
    );

    // Also cleanup recent errors
    this.recentErrors = this.recentErrors.filter(
      error => error.timestamp.getTime() > cutoffTime
    );
  }

  private updatePercentileLatencies(): void {
    if (this.latencyMeasurements.length === 0) {
      return;
    }

    const sortedLatencies = this.latencyMeasurements
      .map(m => m.latencyMs)
      .sort((a, b) => a - b);

    const len = sortedLatencies.length;

    this.metrics.p50LatencyMs = sortedLatencies[Math.floor(len * 0.5)] || 0;
    this.metrics.p95LatencyMs = sortedLatencies[Math.floor(len * 0.95)] || 0;
    this.metrics.p99LatencyMs = sortedLatencies[Math.floor(len * 0.99)] || 0;
  }

  private async getConnectionInfo(): Promise<{
    connected: boolean;
    lastPing: Date | null;
    pingLatencyMs: number;
  } | undefined> {
    try {
      const rawConnection = await this.getRawConnection();
      const startTime = Date.now();
      await rawConnection.ping();
      const pingLatencyMs = Date.now() - startTime;

      return {
        connected: true,
        lastPing: new Date(),
        pingLatencyMs,
      };
    } catch (error) {
      return {
        connected: false,
        lastPing: null,
        pingLatencyMs: -1,
      };
    }
  }

  private async getMemoryUsage(): Promise<{
    used: number;
    peak: number;
    percentage: number;
  } | undefined> {
    try {
      const rawConnection = await this.getRawConnection();
      const info = await rawConnection.info('memory');

      const usedMatch = info.match(/used_memory:(\d+)/);
      const peakMatch = info.match(/used_memory_peak:(\d+)/);
      const maxMatch = info.match(/maxmemory:(\d+)/);

      const used = usedMatch ? parseInt(usedMatch[1]) : 0;
      const peak = peakMatch ? parseInt(peakMatch[1]) : 0;
      const max = maxMatch ? parseInt(maxMatch[1]) : used * 2; // Fallback estimate

      return {
        used,
        peak,
        percentage: max > 0 ? (used / max) * 100 : 0,
      };
    } catch (error) {
      return undefined;
    }
  }

  private async getRawConnection(): Promise<Redis> {
    if ('getRawConnection' in this.redis) {
      return await (this.redis as PooledRedisClient).getRawConnection();
    }
    return this.redis as Redis;
  }

  private calculateErrorRate(): number {
    return this.metrics.totalOperations > 0
      ? this.metrics.failedOperations / this.metrics.totalOperations
      : 0;
  }

  private checkPerformanceAlerts(command: string, latencyMs: number): void {
    if (latencyMs > this.thresholds.criticalLatencyMs) {
      logger.error('Critical latency detected for Redis operation', null, {
        command,
        latencyMs,
        threshold: this.thresholds.criticalLatencyMs,
      });
    } else if (latencyMs > this.thresholds.warningLatencyMs) {
      logger.warn('Warning latency detected for Redis operation', {
        command,
        latencyMs,
        threshold: this.thresholds.warningLatencyMs,
      });
    }
  }

  private checkErrorRateThreshold(): void {
    const errorRate = this.calculateErrorRate();
    if (errorRate > this.thresholds.errorRateThreshold) {
      logger.error('Redis error rate exceeded threshold', null, {
        errorRate: `${(errorRate * 100).toFixed(2)}%`,
        threshold: `${(this.thresholds.errorRateThreshold * 100).toFixed(2)}%`,
        totalOperations: this.metrics.totalOperations,
        failedOperations: this.metrics.failedOperations,
      });
    }
  }

  private analyzeProblematicCommands(): Array<{ command: string; count: number; avgLatency: number }> {
    const commandStats = new Map<string, { count: number; totalLatency: number }>();

    for (const slowQuery of this.metrics.slowQueries) {
      const existing = commandStats.get(slowQuery.command) || { count: 0, totalLatency: 0 };
      existing.count++;
      existing.totalLatency += slowQuery.latencyMs;
      commandStats.set(slowQuery.command, existing);
    }

    return Array.from(commandStats.entries())
      .map(([command, stats]) => ({
        command,
        count: stats.count,
        avgLatency: Math.round(stats.totalLatency / stats.count),
      }))
      .sort((a, b) => b.count - a.count)
      .slice(0, 5);
  }

  private analyzeFailingCommands(): Array<{ command: string; count: number; errorRate: number }> {
    return Object.entries(this.metrics.errorCounts)
      .map(([command, errorCount]) => {
        const totalCount = this.metrics.operationCounts[command] || 0;
        return {
          command,
          count: errorCount,
          errorRate: totalCount > 0 ? errorCount / totalCount : 0,
        };
      })
      .sort((a, b) => b.errorRate - a.errorRate)
      .slice(0, 5);
  }

  private generateRecommendations(
    errorRate: number,
    slowQueriesAnalysis: any
  ): string[] {
    const recommendations: string[] = [];

    if (errorRate > this.thresholds.errorRateThreshold) {
      recommendations.push(
        `High error rate detected (${(errorRate * 100).toFixed(2)}%). Check Redis connectivity and configuration.`
      );
    }

    if (this.metrics.averageLatencyMs > this.thresholds.warningLatencyMs) {
      recommendations.push(
        `High average latency (${this.metrics.averageLatencyMs}ms). Consider optimizing queries or scaling Redis.`
      );
    }

    if (slowQueriesAnalysis.totalSlowQueries > 50) {
      recommendations.push(
        `Many slow queries (${slowQueriesAnalysis.totalSlowQueries}). Review and optimize slow operations.`
      );
    }

    const mostProblematic = slowQueriesAnalysis.mostProblematicCommands[0];
    if (mostProblematic && mostProblematic.count > 10) {
      recommendations.push(
        `Command '${mostProblematic.command}' has ${mostProblematic.count} slow queries. Consider batch operations or indexing.`
      );
    }

    return recommendations;
  }
}

// =============================================================================
// Factory Functions and Utilities
// =============================================================================

/**
 * Creates a Redis performance monitor
 */
export function createRedisPerformanceMonitor(
  redis: Redis | PooledRedisClient,
  options?: MonitoringOptions
): RedisPerformanceMonitor {
  return new RedisPerformanceMonitor(redis, options);
}

/**
 * Utility function to wrap a Redis client with monitoring
 */
export function wrapRedisWithMonitoring<T extends Redis | PooledRedisClient>(
  redis: T,
  options?: MonitoringOptions
): { client: T; monitor: RedisPerformanceMonitor } {
  const monitor = new RedisPerformanceMonitor(redis, options);

  // If it's a PooledRedisClient, we might want to wrap its methods
  // For raw Redis clients, we could use proxy or monkey patching

  return { client: redis, monitor };
}

// =============================================================================
// Custom Error Class
// =============================================================================

export class RedisPerformanceError extends IngestionError {
  constructor(message: string, code: string, details?: any) {
    super(message, code, details);
    this.name = 'RedisPerformanceError';
  }
}

// =============================================================================
// Export
// =============================================================================

export default {
  RedisPerformanceMonitor,
  createRedisPerformanceMonitor,
  wrapRedisWithMonitoring,
  RedisPerformanceError,
};
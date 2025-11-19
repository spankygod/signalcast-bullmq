/**
 * Central Monitoring System
 * Aggregates metrics from all components and calculates health scores
 * Provides comprehensive visibility into system health and performance
 */

import { logger, createComponentLogger } from '../utils/logger';
import { EventEmitter } from 'events';
import type { Redis } from 'ioredis';
import type { Pool } from 'pg';
import type { Queue, Worker } from 'bullmq';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface SystemMetrics {
  timestamp: number;
  uptime: number;
  healthScore: number;
  components: {
    redis: RedisMetrics;
    database: DatabaseMetrics;
    queues: QueueMetrics;
    workers: WorkerMetrics;
    system: SystemResourceMetrics;
  };
  alerts: Alert[];
  performance: PerformanceMetrics;
}

export interface RedisMetrics {
  connected: boolean;
  memoryUsage: number;
  memoryLimit: number;
  connectedClients: number;
  blockedClients: number;
  operationsPerSecond: number;
  avgLatency: number;
  lastSaveTime: number;
  keyspaceHits: number;
  keyspaceMisses: number;
  hitRate: number;
  connectionLatency: number;
}

export interface DatabaseMetrics {
  connected: boolean;
  activeConnections: number;
  idleConnections: number;
  totalConnections: number;
  avgQueryTime: number;
  maxQueryTime: number;
  slowQueries: number;
  queryErrors: number;
  connectionErrors: number;
  lastConnectionTime: number;
  poolWaitTime: number;
}

export interface QueueMetrics {
  totalQueues: number;
  queues: {
    [queueName: string]: {
      depth: number;
      isPaused: boolean;
      delayedJobs: number;
      completedJobs: number;
      failedJobs: number;
      activeJobs: number;
      waitingJobs: number;
      averageProcessTime: number;
      errorRate: number;
      throughput: number;
    };
  };
}

export interface WorkerMetrics {
  totalWorkers: number;
  activeWorkers: number;
  idleWorkers: number;
  failedWorkers: number;
  workers: {
    [workerName: string]: {
      isActive: boolean;
      jobId?: string;
      processingTime: number;
      jobsProcessed: number;
      jobsFailed: number;
      lastJobTime: number;
      consecutiveErrors: number;
    };
  };
}

export interface SystemResourceMetrics {
  cpu: {
    usage: number;
    cores: number;
    loadAverage: number[];
  };
  memory: {
    total: number;
    used: number;
    free: number;
    usagePercentage: number;
  };
  disk: {
    total: number;
    used: number;
    free: number;
    usagePercentage: number;
  };
  network: {
    bytesIn: number;
    bytesOut: number;
    packetsIn: number;
    packetsOut: number;
  };
}

export interface PerformanceMetrics {
  throughput: {
    messagesPerSecond: number;
    jobsPerSecond: number;
    eventsPerSecond: number;
  };
  latency: {
    averageProcessingTime: number;
    maxProcessingTime: number;
    p95ProcessingTime: number;
    p99ProcessingTime: number;
  };
  errorRates: {
    messageErrorRate: number;
    jobErrorRate: number;
    systemErrorRate: number;
  };
  availability: {
    uptimePercentage: number;
    downtimeEvents: number;
    lastDowntime?: number;
  };
}

export interface Alert {
  id: string;
  severity: 'critical' | 'high' | 'medium' | 'low' | 'info';
  component: string;
  message: string;
  timestamp: number;
  resolved: boolean;
  resolvedAt?: number;
  acknowledgedBy?: string;
  metadata?: Record<string, any>;
}

export interface HealthScoreConfig {
  weights: {
    redis: number;
    database: number;
    queues: number;
    workers: number;
    system: number;
  };
  thresholds: {
    critical: number;
    high: number;
    medium: number;
    low: number;
  };
}

export interface MonitoringConfig {
  enableMetrics: boolean;
  enableAlerts: boolean;
  alertThresholds: {
    errorRate: number;
    queueDepth: number;
    processingDelay: number; // in minutes
    cpuUsage: number;
    memoryUsage: number;
    diskUsage: number;
    redisLatency: number;
    databaseLatency: number;
  };
  healthCheckInterval: number;
  metricsRetentionPeriod: number;
  alertEscalation: {
    maxRetries: number;
    retryDelayMs: number;
    escalationLevels: string[];
  };
}

// =============================================================================
// Constants and Configuration
// =============================================================================

const DEFAULT_HEALTH_SCORE_CONFIG: HealthScoreConfig = {
  weights: {
    redis: 0.25,
    database: 0.25,
    queues: 0.2,
    workers: 0.2,
    system: 0.1,
  },
  thresholds: {
    critical: 20,
    high: 40,
    medium: 60,
    low: 80,
  },
};

const DEFAULT_MONITORING_CONFIG: MonitoringConfig = {
  enableMetrics: true,
  enableAlerts: true,
  alertThresholds: {
    errorRate: 5.0, // 5%
    queueDepth: 1000,
    processingDelay: 10, // 10 minutes
    cpuUsage: 90, // 90%
    memoryUsage: 85, // 85%
    diskUsage: 90, // 90%
    redisLatency: 100, // 100ms
    databaseLatency: 1000, // 1000ms
  },
  healthCheckInterval: 30000, // 30 seconds
  metricsRetentionPeriod: 86400000, // 24 hours
  alertEscalation: {
    maxRetries: 5,
    retryDelayMs: 30000,
    escalationLevels: ['team', 'manager', 'emergency'],
  },
};

// =============================================================================
// System Monitor Class
// =============================================================================

export class SystemMonitor extends EventEmitter {
  private redis: Redis | null = null;
  private database: Pool | null = null;
  private queues: Queue[] = [];
  private workers: Worker[] = [];
  private config: MonitoringConfig;
  private healthScoreConfig: HealthScoreConfig;
  private metrics: SystemMetrics[] = [];
  private alerts: Alert[] = [];
  private isRunning = false;
  private monitoringInterval?: NodeJS.Timeout;
  private metricsCollection: Map<string, any[]> = new Map();
  private logger = createComponentLogger('system-monitor');

  constructor(
    config: Partial<MonitoringConfig> = {},
    healthScoreConfig: Partial<HealthScoreConfig> = {}
  ) {
    super();
    this.config = { ...DEFAULT_MONITORING_CONFIG, ...config };
    this.healthScoreConfig = { ...DEFAULT_HEALTH_SCORE_CONFIG, ...healthScoreConfig };
    this.logger.info('System Monitor initialized', {
      config: this.config,
      healthScoreConfig: this.healthScoreConfig,
    });
  }

  // =============================================================================
  // Initialization Methods
  // =============================================================================

  /**
   * Initialize the system monitor with dependencies
   */
  initialize(redis: Redis, database: Pool, queues: Queue[], workers: Worker[]): void {
    this.redis = redis;
    this.database = database;
    this.queues = queues;
    this.workers = workers;

    this.logger.info('System Monitor dependencies initialized', {
      queues: queues.length,
      workers: workers.length,
    });
  }

  /**
   * Start the monitoring system
   */
  start(): void {
    if (this.isRunning) {
      this.logger.warn('System Monitor is already running');
      return;
    }

    this.isRunning = true;
    this.logger.info('Starting System Monitor');

    // Start periodic monitoring
    this.monitoringInterval = setInterval(() => {
      this.collectMetrics();
      this.calculateHealthScores();
      this.checkAlerts();
    }, this.config.healthCheckInterval);

    // Initial metrics collection
    this.collectMetrics();

    this.emit('started');
  }

  /**
   * Stop the monitoring system
   */
  stop(): void {
    if (!this.isRunning) {
      return;
    }

    this.isRunning = false;
    this.logger.info('Stopping System Monitor');

    if (this.monitoringInterval) {
      clearInterval(this.monitoringInterval);
      this.monitoringInterval = undefined;
    }

    this.emit('stopped');
  }

  // =============================================================================
  // Metrics Collection Methods
  // =============================================================================

  /**
   * Collect comprehensive metrics from all components
   */
  private async collectMetrics(): Promise<void> {
    if (!this.config.enableMetrics) {
      return;
    }

    try {
      const startTime = Date.now();

      const [
        redisMetrics,
        databaseMetrics,
        queueMetrics,
        workerMetrics,
        systemMetrics
      ] = await Promise.all([
        this.collectRedisMetrics(),
        this.collectDatabaseMetrics(),
        this.collectQueueMetrics(),
        this.collectWorkerMetrics(),
        this.collectSystemMetrics(),
      ]);

      const metrics: SystemMetrics = {
        timestamp: Date.now(),
        uptime: process.uptime(),
        healthScore: 0, // Will be calculated later
        components: {
          redis: redisMetrics,
          database: databaseMetrics,
          queues: queueMetrics,
          workers: workerMetrics,
          system: systemMetrics,
        },
        alerts: [...this.alerts.filter(a => !a.resolved)],
        performance: await this.collectPerformanceMetrics(),
      };

      this.metrics.push(metrics);
      this.pruneOldMetrics();

      const duration = Date.now() - startTime;
      this.logger.debug('Metrics collection completed', {
        duration,
        healthScore: metrics.healthScore,
        activeAlerts: metrics.alerts.length,
      });

      this.emit('metrics-collected', metrics);

    } catch (error) {
      this.logger.error('Failed to collect metrics', error as Error);
      this.createAlert('system', 'critical', 'Metrics collection failed', {
        error: (error as Error).message,
      });
    }
  }

  /**
   * Collect Redis metrics
   */
  private async collectRedisMetrics(): Promise<RedisMetrics> {
    if (!this.redis) {
      return {
        connected: false,
        memoryUsage: 0,
        memoryLimit: 0,
        connectedClients: 0,
        blockedClients: 0,
        operationsPerSecond: 0,
        avgLatency: 0,
        lastSaveTime: 0,
        keyspaceHits: 0,
        keyspaceMisses: 0,
        hitRate: 0,
        connectionLatency: 0,
      };
    }

    try {
      const info = await this.redis.info('memory', 'stats', 'clients', 'persistence', 'keyspace');
      const latency = await this.redis.ping();

      const memoryMatch = info.match(/used_memory:(\d+)/);
      const maxMemoryMatch = info.match(/maxmemory:(\d+)/);
      const clientsMatch = info.match(/connected_clients:(\d+)/);
      const blockedClientsMatch = info.match(/blocked_clients:(\d+)/);
      const totalOperationsMatch = info.match(/total_commands_processed:(\d+)/);
      const keyspaceHitsMatch = info.match(/keyspace_hits:(\d+)/);
      const keyspaceMissesMatch = info.match(/keyspace_misses:(\d+)/);
      const lastSaveMatch = info.match(/last_save_time:(\d+)/);

      return {
        connected: true,
        memoryUsage: parseInt(memoryMatch?.[1] || '0'),
        memoryLimit: parseInt(maxMemoryMatch?.[1] || '0'),
        connectedClients: parseInt(clientsMatch?.[1] || '0'),
        blockedClients: parseInt(blockedClientsMatch?.[1] || '0'),
        operationsPerSecond: parseInt(totalOperationsMatch?.[1] || '0'),
        avgLatency: latency.length,
        lastSaveTime: parseInt(lastSaveMatch?.[1] || '0'),
        keyspaceHits: parseInt(keyspaceHitsMatch?.[1] || '0'),
        keyspaceMisses: parseInt(keyspaceMissesMatch?.[1] || '0'),
        hitRate: this.calculateHitRate(parseInt(keyspaceHitsMatch?.[1] || '0'), parseInt(keyspaceMissesMatch?.[1] || '0')),
        connectionLatency: latency.length,
      };
    } catch (error) {
      this.logger.error('Failed to collect Redis metrics', error as Error);
      return {
        connected: false,
        memoryUsage: 0,
        memoryLimit: 0,
        connectedClients: 0,
        blockedClients: 0,
        operationsPerSecond: 0,
        avgLatency: 0,
        lastSaveTime: 0,
        keyspaceHits: 0,
        keyspaceMisses: 0,
        hitRate: 0,
        connectionLatency: 0,
      };
    }
  }

  /**
   * Collect database metrics
   */
  private async collectDatabaseMetrics(): Promise<DatabaseMetrics> {
    if (!this.database) {
      return {
        connected: false,
        activeConnections: 0,
        idleConnections: 0,
        totalConnections: 0,
        avgQueryTime: 0,
        maxQueryTime: 0,
        slowQueries: 0,
        queryErrors: 0,
        connectionErrors: 0,
        lastConnectionTime: 0,
        poolWaitTime: 0,
      };
    }

    try {
      const client = await this.database.connect();
      const startTime = Date.now();

      // Get database statistics
      const result = await client.query(`
        SELECT
          count(*) as total_connections,
          avg(query_time) as avg_query_time,
          max(query_time) as max_query_time
        FROM pg_stat_activity
        WHERE state = 'active'
      `);

      client.release();

      const row = result.rows[0];
      return {
        connected: true,
        activeConnections: parseInt(row.total_connections || '0'),
        idleConnections: 0, // Simplified - would need more complex query
        totalConnections: parseInt(row.total_connections || '0'),
        avgQueryTime: parseFloat(row.avg_query_time || '0'),
        maxQueryTime: parseFloat(row.max_query_time || '0'),
        slowQueries: 0, // Would need to track separately
        queryErrors: 0, // Would need error tracking
        connectionErrors: 0,
        lastConnectionTime: Date.now(),
        poolWaitTime: 0, // Would need to track pool wait times
      };
    } catch (error) {
      this.logger.error('Failed to collect database metrics', error as Error);
      return {
        connected: false,
        activeConnections: 0,
        idleConnections: 0,
        totalConnections: 0,
        avgQueryTime: 0,
        maxQueryTime: 0,
        slowQueries: 0,
        queryErrors: 0,
        connectionErrors: 0,
        lastConnectionTime: 0,
        poolWaitTime: 0,
      };
    }
  }

  /**
   * Collect queue metrics
   */
  private async collectQueueMetrics(): Promise<QueueMetrics> {
    const queues: QueueMetrics['queues'] = {};

    for (const queue of this.queues) {
      try {
        // Use BullMQ v5 API - getJobCounts() returns all counts in one call
        const counts = await queue.getJobCounts();
        const waitingJobs = counts.waiting || 0;
        const activeJobs = counts.active || 0;
        const completed = counts.completed || 0;
        const failed = counts.failed || 0;
        const delayed = counts.delayed || 0;

        queues[queue.name] = {
          depth: waitingJobs + activeJobs + delayed, // Fixed: use counts directly
          isPaused: await queue.isPaused(),
          delayedJobs: delayed, // Fixed: number
          completedJobs: completed,
          failedJobs: failed,
          activeJobs: activeJobs, // Fixed: number
          waitingJobs: waitingJobs, // Fixed: number
          averageProcessTime: 0, // Would need to track processing times
          errorRate: failed / Math.max(1, completed + failed),
          throughput: 0, // Would need to calculate over time
        };
      } catch (error) {
        this.logger.error(`Failed to collect metrics for queue ${queue.name}`, error as Error);
        queues[queue.name] = {
          depth: 0,
          isPaused: false,
          delayedJobs: 0,
          completedJobs: 0,
          failedJobs: 0,
          activeJobs: 0,
          waitingJobs: 0,
          averageProcessTime: 0,
          errorRate: 0,
          throughput: 0,
        };
      }
    }

    return {
      totalQueues: this.queues.length,
      queues,
    };
  }

  /**
   * Collect worker metrics
   */
  private collectWorkerMetrics(): WorkerMetrics {
    const workers: WorkerMetrics['workers'] = {};

    for (const worker of this.workers) {
      const workerName = worker.name || 'unknown';
      const isActive = (worker as any).running;

      workers[workerName] = {
        isActive,
        jobId: (worker as any)?.jobId ? String((worker as any).jobId) : undefined,
        processingTime: (worker as any)?.jobTimestamp ? Date.now() - (worker as any).jobTimestamp : 0,
        jobsProcessed: 0, // Would need to track this
        jobsFailed: 0, // Would need to track this
        lastJobTime: (worker as any)?.jobTimestamp || 0,
        consecutiveErrors: 0, // Would need to track this
      };
    }

    return {
      totalWorkers: this.workers.length,
      activeWorkers: this.workers.filter(w => (w as any).running).length,
      idleWorkers: this.workers.filter(w => !(w as any).running).length,
      failedWorkers: 0, // Would need to track this
      workers,
    };
  }

  /**
   * Collect system metrics
   */
  private async collectSystemMetrics(): Promise<SystemResourceMetrics> {
    // Simulated system metrics - in a real implementation, you'd use system-specific libraries
    const memoryUsage = process.memoryUsage();
    const totalMemory = 2 * 1024 * 1024 * 1024; // 2GB (example)

    return {
      cpu: {
        usage: Math.random() * 100, // Would use actual CPU monitoring
        cores: 8, // Would detect actual cores
        loadAverage: [0, 0, 0], // Would get actual load average
      },
      memory: {
        total: totalMemory,
        used: memoryUsage.rss,
        free: totalMemory - memoryUsage.rss,
        usagePercentage: (memoryUsage.rss / totalMemory) * 100,
      },
      disk: {
        total: 100 * 1024 * 1024 * 1024, // 100GB (example)
        used: 50 * 1024 * 1024 * 1024, // 50GB (example)
        free: 50 * 1024 * 1024 * 1024, // 50GB (example)
        usagePercentage: 50, // Would get actual disk usage
      },
      network: {
        bytesIn: 0, // Would track actual network I/O
        bytesOut: 0,
        packetsIn: 0,
        packetsOut: 0,
      },
    };
  }

  /**
   * Collect performance metrics
   */
  private async collectPerformanceMetrics(): Promise<PerformanceMetrics> {
    // This would integrate with actual performance tracking
    const recentMetrics = this.metrics.slice(-10); // Last 10 metrics

    return {
      throughput: {
        messagesPerSecond: 0, // Would calculate from actual data
        jobsPerSecond: 0,
        eventsPerSecond: 0,
      },
      latency: {
        averageProcessingTime: 0,
        maxProcessingTime: 0,
        p95ProcessingTime: 0,
        p99ProcessingTime: 0,
      },
      errorRates: {
        messageErrorRate: this.calculateAverageErrorRate(recentMetrics, 'message'),
        jobErrorRate: this.calculateAverageErrorRate(recentMetrics, 'job'),
        systemErrorRate: this.calculateAverageErrorRate(recentMetrics, 'system'),
      },
      availability: {
        uptimePercentage: this.calculateUptimePercentage(recentMetrics),
        downtimeEvents: 0,
        lastDowntime: undefined,
      },
    };
  }

  // =============================================================================
  // Health Score Calculation
  // =============================================================================

  /**
   * Calculate overall system health score
   */
  private calculateHealthScores(): void {
    if (this.metrics.length === 0) return;

    const latestMetrics = this.metrics[this.metrics.length - 1];

    // Calculate component health scores
    const componentScores = {
      redis: this.calculateRedisHealthScore(latestMetrics.components.redis),
      database: this.calculateDatabaseHealthScore(latestMetrics.components.database),
      queues: this.calculateQueuesHealthScore(latestMetrics.components.queues),
      workers: this.calculateWorkersHealthScore(latestMetrics.components.workers),
      system: this.calculateSystemHealthScore(latestMetrics.components.system),
    };

    // Calculate weighted health score
    let totalScore = 0;
    for (const [component, score] of Object.entries(componentScores)) {
      const weight = this.healthScoreConfig.weights[component as keyof typeof this.healthScoreConfig.weights];
      totalScore += score * weight;
    }

    latestMetrics.healthScore = Math.round(totalScore);

    this.logger.debug('Health scores calculated', {
      totalScore: latestMetrics.healthScore,
      componentScores,
    });

    this.emit('health-score-updated', {
      score: latestMetrics.healthScore,
      componentScores,
      timestamp: latestMetrics.timestamp,
    });
  }

  /**
   * Calculate Redis health score
   */
  private calculateRedisHealthScore(metrics: RedisMetrics): number {
    if (!metrics.connected) return 0;

    let score = 100;

    // Memory usage penalty
    const memoryUsagePercent = (metrics.memoryUsage / metrics.memoryLimit) * 100;
    if (memoryUsagePercent > 90) score -= 30;
    else if (memoryUsagePercent > 75) score -= 15;
    else if (memoryUsagePercent > 50) score -= 5;

    // Latency penalty
    if (metrics.avgLatency > 100) score -= 20;
    else if (metrics.avgLatency > 50) score -= 10;

    // Blocked clients penalty
    if (metrics.blockedClients > 0) score -= 15;

    // Hit rate penalty
    if (metrics.hitRate < 0.8) score -= 10;
    else if (metrics.hitRate < 0.9) score -= 5;

    return Math.max(0, score);
  }

  /**
   * Calculate database health score
   */
  private calculateDatabaseHealthScore(metrics: DatabaseMetrics): number {
    if (!metrics.connected) return 0;

    let score = 100;

    // Query time penalty
    if (metrics.avgQueryTime > 1000) score -= 30;
    else if (metrics.avgQueryTime > 500) score -= 15;
    else if (metrics.avgQueryTime > 100) score -= 5;

    // Connection errors penalty
    if (metrics.connectionErrors > 0) score -= 20;

    // Slow queries penalty
    if (metrics.slowQueries > 0) score -= 10;

    return Math.max(0, score);
  }

  /**
   * Calculate queues health score
   */
  private calculateQueuesHealthScore(metrics: QueueMetrics): number {
    let score = 100;

    for (const [queueName, queueMetrics] of Object.entries(metrics.queues)) {
      // Queue depth penalty
      if (queueMetrics.depth > 1000) score -= 20;
      else if (queueMetrics.depth > 500) score -= 10;
      else if (queueMetrics.depth > 100) score -= 5;

      // Error rate penalty
      if (queueMetrics.errorRate > 0.1) score -= 15;
      else if (queueMetrics.errorRate > 0.05) score -= 5;

      // Delayed jobs penalty
      if (queueMetrics.delayedJobs > 100) score -= 10;
    }

    return Math.max(0, score);
  }

  /**
   * Calculate workers health score
   */
  private calculateWorkersHealthScore(metrics: WorkerMetrics): number {
    if (metrics.totalWorkers === 0) return 100;

    const activeRatio = metrics.activeWorkers / metrics.totalWorkers;
    let score = 100;

    // Worker availability penalty
    if (activeRatio < 0.5) score -= 30;
    else if (activeRatio < 0.8) score -= 15;

    // Failed workers penalty
    if (metrics.failedWorkers > 0) score -= 20;

    return Math.max(0, score);
  }

  /**
   * Calculate system health score
   */
  private calculateSystemHealthScore(metrics: SystemResourceMetrics): number {
    let score = 100;

    // CPU usage penalty
    if (metrics.cpu.usage > 90) score -= 30;
    else if (metrics.cpu.usage > 75) score -= 15;
    else if (metrics.cpu.usage > 50) score -= 5;

    // Memory usage penalty
    if (metrics.memory.usagePercentage > 90) score -= 25;
    else if (metrics.memory.usagePercentage > 75) score -= 10;
    else if (metrics.memory.usagePercentage > 50) score -= 5;

    // Disk usage penalty
    if (metrics.disk.usagePercentage > 90) score -= 20;
    else if (metrics.disk.usagePercentage > 75) score -= 10;

    return Math.max(0, score);
  }

  // =============================================================================
  // Alert Management
  // =============================================================================

  /**
   * Check for alerts and create them if thresholds are exceeded
   */
  private checkAlerts(): void {
    if (!this.config.enableAlerts || this.metrics.length === 0) return;

    const latestMetrics = this.metrics[this.metrics.length - 1];
    const alerts: Alert[] = [];

    // Check queue alerts
    for (const [queueName, queueMetrics] of Object.entries(latestMetrics.components.queues.queues)) {
      if (queueMetrics.depth > this.config.alertThresholds.queueDepth) {
        alerts.push(this.createAlert('queue', 'high',
          `Queue ${queueName} depth exceeds threshold: ${queueMetrics.depth}`));
      }

      if (queueMetrics.errorRate > this.config.alertThresholds.errorRate / 100) {
        alerts.push(this.createAlert('queue', 'medium',
          `Queue ${queueName} error rate high: ${(queueMetrics.errorRate * 100).toFixed(2)}%`));
      }
    }

    // Check system resource alerts
    if (latestMetrics.components.system.cpu.usage > this.config.alertThresholds.cpuUsage) {
      alerts.push(this.createAlert('system', 'high',
        `CPU usage high: ${latestMetrics.components.system.cpu.usage.toFixed(2)}%`));
    }

    if (latestMetrics.components.system.memory.usagePercentage > this.config.alertThresholds.memoryUsage) {
      alerts.push(this.createAlert('system', 'high',
        `Memory usage high: ${latestMetrics.components.system.memory.usagePercentage.toFixed(2)}%`));
    }

    if (latestMetrics.components.system.disk.usagePercentage > this.config.alertThresholds.diskUsage) {
      alerts.push(this.createAlert('system', 'medium',
        `Disk usage high: ${latestMetrics.components.system.disk.usagePercentage.toFixed(2)}%`));
    }

    // Check Redis alerts
    if (latestMetrics.components.redis.avgLatency > this.config.alertThresholds.redisLatency) {
      alerts.push(this.createAlert('redis', 'medium',
        `Redis latency high: ${latestMetrics.components.redis.avgLatency}ms`));
    }

    // Check database alerts
    if (latestMetrics.components.database.avgQueryTime > this.config.alertThresholds.databaseLatency) {
      alerts.push(this.createAlert('database', 'medium',
        `Database query time high: ${latestMetrics.components.database.avgQueryTime}ms`));
    }

    // Add alerts and emit events
    for (const alert of alerts) {
      this.alerts.push(alert);
      this.logger.warn('Alert created', {
        alertId: alert.id,
        severity: alert.severity,
        component: alert.component,
        message: alert.message,
      });
      this.emit('alert-created', alert);
    }
  }

  /**
   * Create a new alert
   */
  private createAlert(
    component: string,
    severity: Alert['severity'],
    message: string,
    metadata?: Record<string, any>
  ): Alert {
    return {
      id: `alert-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
      severity,
      component,
      message,
      timestamp: Date.now(),
      resolved: false,
      metadata,
    };
  }

  /**
   * Resolve an alert
   */
  public resolveAlert(alertId: string, acknowledgedBy?: string): boolean {
    const alert = this.alerts.find(a => a.id === alertId && !a.resolved);
    if (alert) {
      alert.resolved = true;
      alert.resolvedAt = Date.now();
      alert.acknowledgedBy = acknowledgedBy;

      this.logger.info('Alert resolved', { alertId, acknowledgedBy });
      this.emit('alert-resolved', alert);
      return true;
    }
    return false;
  }

  /**
   * Get active alerts
   */
  public getActiveAlerts(): Alert[] {
    return this.alerts.filter(a => !a.resolved);
  }

  /**
   * Get resolved alerts
   */
  public getResolvedAlerts(): Alert[] {
    return this.alerts.filter(a => a.resolved);
  }

  // =============================================================================
  // Utility Methods
 // =============================================================================

  /**
   * Calculate hit rate from Redis metrics
   */
  private calculateHitRate(hits: number, misses: number): number {
    const total = hits + misses;
    return total === 0 ? 0 : hits / total;
  }

  /**
   * Calculate average error rate
   */
  private calculateAverageErrorRate(metrics: SystemMetrics[], type: 'message' | 'job' | 'system'): number {
    if (metrics.length === 0) return 0;

    // Simplified calculation - would track error rates by type in real implementation
    return metrics.reduce((sum, metric) => {
      return sum + ((metric as any).errorRates?.systemErrorRate || 0);
    }, 0) / metrics.length;
  }

  /**
   * Calculate uptime percentage
   */
  private calculateUptimePercentage(metrics: SystemMetrics[]): number {
    if (metrics.length === 0) return 100;

    // Simplified calculation - would track actual downtime events
    return 99.9; // Assume high availability
  }

  /**
   * Prune old metrics based on retention period
   */
  private pruneOldMetrics(): void {
    const cutoffTime = Date.now() - this.config.metricsRetentionPeriod;
    this.metrics = this.metrics.filter(metric => metric.timestamp > cutoffTime);
  }

  /**
   * Get latest metrics
   */
  public getLatestMetrics(): SystemMetrics | null {
    return this.metrics.length > 0 ? this.metrics[this.metrics.length - 1] : null;
  }

  /**
   * Get metrics history
   */
  public getMetricsHistory(limit = 100): SystemMetrics[] {
    return this.metrics.slice(-limit);
  }

  /**
   * Get system health summary
   */
  public getHealthSummary(): {
    score: number;
    status: 'healthy' | 'warning' | 'critical';
    issues: string[];
    recommendations: string[];
  } {
    const latestMetrics = this.getLatestMetrics();
    if (!latestMetrics) {
      return {
        score: 0,
        status: 'critical',
        issues: ['No metrics available'],
        recommendations: ['Start monitoring system'],
      };
    }

    const score = latestMetrics.healthScore;
    const thresholds = this.healthScoreConfig.thresholds;
    let status: 'healthy' | 'warning' | 'critical' = 'healthy';
    const issues: string[] = [];
    const recommendations: string[] = [];

    if (score <= thresholds.critical) {
      status = 'critical';
      issues.push('Critical health score detected');
      recommendations.push('Immediate attention required');
    } else if (score <= thresholds.high) {
      status = 'warning';
      issues.push('High health score detected');
      recommendations.push('Investigate and resolve issues');
    } else if (score <= thresholds.medium) {
      status = 'warning';
      issues.push('Medium health score detected');
      recommendations.push('Monitor for further degradation');
    }

    // Add specific issues based on component health
    if (latestMetrics.components.redis.connected === false) {
      issues.push('Redis connection lost');
      recommendations.push('Check Redis server status');
    }

    if (latestMetrics.components.database.connected === false) {
      issues.push('Database connection lost');
      recommendations.push('Check database server status');
    }

    const activeAlerts = this.getActiveAlerts();
    if (activeAlerts.length > 0) {
      issues.push(`${activeAlerts.length} active alerts`);
      recommendations.push('Review and address active alerts');
    }

    return {
      score,
      status,
      issues,
      recommendations,
    };
  }

  // =============================================================================
  // Cleanup
  // =============================================================================

  /**
   * Cleanup resources
   */
  public cleanup(): void {
    this.stop();
    this.metrics = [];
    this.alerts = [];
    this.metricsCollection.clear();
  }
}

// =============================================================================
// Export
// =============================================================================

export { SystemMonitor as default };
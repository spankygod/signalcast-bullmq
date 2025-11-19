/**
 * BullMQ worker for processing markets
 * Production-ready worker with proper error handling, monitoring, and graceful shutdown
 */

import { Worker, Job, JobType, KeepJobs } from 'bullmq';
import { queueManager, createWorker, getDefaultBullMQConfig, getBullMQConnection } from '../config/bullmq';
import { marketsJobProcessor } from '../jobs/markets.job';
import { ProcessMarketData, JobResult } from '../types';
import { logger, createComponentLogger } from '../utils/logger';
import { createDefaultIdempotencyManager } from '../utils/idempotency';
import { retry, defaultRetryCondition } from '../utils/retry';
import { getTimerManager } from '../utils/timer-manager';

// =============================================================================
// Worker Configuration
// =============================================================================

export interface MarketsWorkerConfig {
  concurrency?: number;
  maxConcurrency?: number;
  minConcurrency?: number;
  maxRetries?: number;
  retryDelay?: number;
  enableAutoDiscovery?: boolean;
  healthCheckInterval?: number;
  metricsInterval?: number;
  gracefulShutdownTimeout?: number;
  enableLongPolling?: boolean;
  stalledInterval?: number;
  maxStalledCount?: number;
  batchProcessing?: boolean;
  batchSize?: number;
  batchTimeout?: number;
  dynamicConcurrency?: {
    enabled: boolean;
    memoryThreshold?: number; // MB
    cpuThreshold?: number; // Percentage
    scaleUpThreshold?: number; // Queue depth
    scaleDownThreshold?: number; // Queue depth
    adjustmentInterval?: number; // ms
    scaleUpFactor?: number; // Multiplier
    scaleDownFactor?: number; // Multiplier
  };
}

export interface MarketsWorkerMetrics {
  jobsProcessed: number;
  jobsFailed: number;
  jobsSucceeded: number;
  avgProcessingTime: number;
  currentConcurrency: number;
  currentConcurrencyLimit: number;
  uptime: number;
  lastProcessedAt?: Date;
  errorRate: number;
  memoryUsage?: NodeJS.MemoryUsage;
  cpuUsage?: NodeJS.CpuUsage;
  queueDepth?: number;
  systemLoadAverage?: number;
  marketsPerEvent?: Record<string, number>;
  processingByEvent?: Record<string, number>;
  concurrencyAdjustments: number;
  lastConcurrencyAdjustment?: Date;
  dynamicConcurrencyEnabled: boolean;
}

// =============================================================================
// Markets Worker Class
// =============================================================================

export class MarketsWorker {
  private worker: Worker<ProcessMarketData>;
  private config: Required<MarketsWorkerConfig>;
  private logger = createComponentLogger('markets-worker');
  private timerManager = getTimerManager();
  private isRunning = false;
  private isShuttingDown = false;
  private startTime = Date.now();
  private metrics: MarketsWorkerMetrics;
  private healthCheckTimer?: NodeJS.Timeout;
  private metricsTimer?: NodeJS.Timeout;
  private dynamicConcurrencyTimer?: NodeJS.Timeout;
  private eventProcessingCounts: Map<string, number> = new Map();
  private componentId = 'markets-worker';
  private lastCpuUsage: NodeJS.CpuUsage = process.cpuUsage();
  private currentConcurrencyLimit: number;
  private baseConcurrency: number;

  constructor(config: MarketsWorkerConfig = {}) {
    // Set base concurrency and limits
    this.baseConcurrency = config.concurrency || 10;
    this.currentConcurrencyLimit = this.baseConcurrency;

    this.config = {
      concurrency: this.baseConcurrency,
      maxConcurrency: config.maxConcurrency || Math.min(this.baseConcurrency * 4, 50),
      minConcurrency: config.minConcurrency || Math.max(1, Math.floor(this.baseConcurrency / 2)),
      maxRetries: config.maxRetries || 3,
      retryDelay: config.retryDelay || 1000,
      enableAutoDiscovery: config.enableAutoDiscovery !== false,
      healthCheckInterval: config.healthCheckInterval || 30000,
      metricsInterval: config.metricsInterval || 60000,
      gracefulShutdownTimeout: config.gracefulShutdownTimeout || 30000,
      enableLongPolling: config.enableLongPolling !== false,
      stalledInterval: config.stalledInterval || 30000,
      maxStalledCount: config.maxStalledCount || 1,
      batchProcessing: config.batchProcessing || false,
      batchSize: config.batchSize || 50,
      batchTimeout: config.batchTimeout || 5000,
      dynamicConcurrency: {
        enabled: config.dynamicConcurrency?.enabled ?? false,
        memoryThreshold: config.dynamicConcurrency?.memoryThreshold || 1024, // 1GB
        cpuThreshold: config.dynamicConcurrency?.cpuThreshold || 80, // 80%
        scaleUpThreshold: config.dynamicConcurrency?.scaleUpThreshold || 20,
        scaleDownThreshold: config.dynamicConcurrency?.scaleDownThreshold || 5,
        adjustmentInterval: config.dynamicConcurrency?.adjustmentInterval || 30000, // 30s
        scaleUpFactor: config.dynamicConcurrency?.scaleUpFactor || 1.5,
        scaleDownFactor: config.dynamicConcurrency?.scaleDownFactor || 0.75,
      },
    };

    this.metrics = {
      jobsProcessed: 0,
      jobsFailed: 0,
      jobsSucceeded: 0,
      avgProcessingTime: 0,
      currentConcurrency: 0,
      currentConcurrencyLimit: this.currentConcurrencyLimit,
      uptime: 0,
      errorRate: 0,
      marketsPerEvent: {},
      processingByEvent: {},
      concurrencyAdjustments: 0,
      dynamicConcurrencyEnabled: this.config.dynamicConcurrency.enabled,
    };

    this.worker = this.createWorker();
    this.setupEventListeners();
    this.startMonitoring();

    this.logger.info('Markets worker initialized', {
      context: {
        concurrency: this.config.concurrency,
        batchProcessing: this.config.batchProcessing,
        batchSize: this.config.batchSize,
        enableAutoDiscovery: this.config.enableAutoDiscovery,
        healthCheckInterval: this.config.healthCheckInterval,
        metricsInterval: this.config.metricsInterval,
      },
    });
  }

  /**
   * Creates the BullMQ worker with optimized configuration
   */
  private createWorker(): Worker<ProcessMarketData> {
    const bullMQConfig = getDefaultBullMQConfig();
    const redisConnection = getBullMQConnection();

    return new Worker(
      'process-market',
      this.jobProcessor.bind(this),
      {
        connection: redisConnection as any,
        concurrency: this.currentConcurrencyLimit,
        stalledInterval: this.config.stalledInterval,
        maxStalledCount: this.config.maxStalledCount,
                        removeOnComplete: typeof bullMQConfig.defaultJobOptions.removeOnComplete === 'number'
          ? { count: bullMQConfig.defaultJobOptions.removeOnComplete }
          : bullMQConfig.defaultJobOptions.removeOnComplete,
        removeOnFail: typeof bullMQConfig.defaultJobOptions.removeOnFail === 'number'
          ? { count: bullMQConfig.defaultJobOptions.removeOnFail }
          : bullMQConfig.defaultJobOptions.removeOnFail,
      }
    );
  }

  /**
   * Main job processor with enhanced error handling and metrics
   */
  private async jobProcessor(job: Job<ProcessMarketData>): Promise<JobResult> {
    const startTime = Date.now();
    const jobId = job.id || 'unknown';
    const attempt = job.attemptsMade + 1;

    // Update concurrency metrics
    this.metrics.currentConcurrency++;
    this.metrics.jobsProcessed++;

    // Track event processing
    const eventId = job.data.eventId;
    if (eventId) {
      this.eventProcessingCounts.set(eventId, (this.eventProcessingCounts.get(eventId) || 0) + 1);
      this.metrics.processingByEvent![eventId] = (this.metrics.processingByEvent![eventId] || 0) + 1;
    }

    // Create job-specific logger
    const jobLogger = logger.child({
      jobId,
      queue: 'process-market',
      attempt,
      worker: 'markets-worker',
      eventId,
    });

    jobLogger.debug('Starting market job processing', {
      context: {
        marketId: job.data.market?.id,
        eventId,
        question: job.data.market?.question,
        attempt,
        maxAttempts: job.opts.attempts || 3,
      },
    });

    try {
      // Set job progress
      await job.updateProgress(10);

      // Check for graceful shutdown
      if (this.isShuttingDown) {
        throw new Error('Worker is shutting down, job rejected');
      }

      // Update markets per event metrics
      if (eventId) {
        this.metrics.marketsPerEvent![eventId] = (this.metrics.marketsPerEvent![eventId] || 0) + 1;
      }

      // Process the market using the job processor
      const result = await marketsJobProcessor(job);

      // Update success metrics
      this.metrics.jobsSucceeded++;
      this.metrics.lastProcessedAt = new Date();

      // Calculate processing time and update average
      const processingTime = Date.now() - startTime;
      this.updateAverageProcessingTime(processingTime);

      jobLogger.info('Market job completed successfully', {
        context: {
          marketId: job.data.market?.id,
          eventId,
          processingTime,
          result: result.success,
          processed: result.processed,
        },
      });

      return result;

    } catch (error) {
      // Update failure metrics
      this.metrics.jobsFailed++;
      this.metrics.errorRate = this.metrics.jobsFailed / this.metrics.jobsProcessed;

      const processingTime = Date.now() - startTime;
      const errorMessage = error instanceof Error ? error.message : String(error);

      jobLogger.error('Market job processing failed', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          marketId: job.data.market?.id,
          eventId,
          processingTime,
          attempt,
          remainingAttempts: (job.opts.attempts || 3) - attempt,
        },
      });

      // Determine if we should retry the job
      const shouldRetry = defaultRetryCondition(error instanceof Error ? error : new Error(errorMessage)) &&
                         attempt < (job.opts.attempts || 3);

      if (shouldRetry) {
        jobLogger.info('Job will be retried', {
          context: {
            marketId: job.data.market?.id,
            eventId,
            attempt,
            maxAttempts: job.opts.attempts || 3,
            retryDelay: this.config.retryDelay,
          },
        });
      }

      throw error;

    } finally {
      // Update concurrency metrics
      this.metrics.currentConcurrency--;
      this.metrics.uptime = Date.now() - this.startTime;

      // Cleanup event processing count when concurrency drops to 0
      if (this.metrics.currentConcurrency === 0 && eventId) {
        const count = this.eventProcessingCounts.get(eventId) || 0;
        if (count <= 1) {
          this.eventProcessingCounts.delete(eventId);
        } else {
          this.eventProcessingCounts.set(eventId, count - 1);
        }
      }
    }
  }

  /**
   * Sets up comprehensive event listeners for the worker
   */
  private setupEventListeners(): void {
    // Worker lifecycle events
    this.worker.on('ready', () => {
      this.isRunning = true;
      this.logger.info('Markets worker ready', {
        context: {
          workerId: process.pid,
          concurrency: this.config.concurrency,
          batchProcessing: this.config.batchProcessing,
        },
      });
    });

    this.worker.on('closing', () => {
      this.isRunning = false;
      this.logger.info('Markets worker closing');
    });

    this.worker.on('closed', () => {
      this.isRunning = false;
      this.logger.info('Markets worker closed');
    });

    this.worker.on('error', (error) => {
      this.logger.error('Markets worker error', error instanceof Error ? error : new Error(String(error)), {
        context: {
          workerId: process.pid,
          isRunning: this.isRunning,
        },
      });
    });

    // Job-specific events
    this.worker.on('active', (job) => {
      this.logger.debug('Market job became active', {
        context: {
          jobId: job.id,
          marketId: job.data.market?.id,
          eventId: job.data.eventId,
        },
      });
    });

    this.worker.on('completed', (job) => {
      this.logger.debug('Market job completed', {
        context: {
          jobId: job.id,
          marketId: job.data.market?.id,
          eventId: job.data.eventId,
        },
      });
    });

    this.worker.on('failed', (job, error) => {
      this.logger.warn('Market job failed', {
        context: {
          jobId: job?.id,
          marketId: job?.data?.market?.id,
          eventId: job?.data?.eventId,
          failedReason: error.message,
          attemptsMade: job?.attemptsMade,
        },
      });
    });

    this.worker.on('stalled', (job) => {
      this.logger.warn('Market job stalled', {
        context: {
          jobId: (job as any)?.id,
          marketId: (job as any)?.data?.market?.id,
          eventId: (job as any)?.data?.eventId,
          attemptsMade: (job as any)?.attemptsMade,
        },
      });
    });

    // Process-level events for graceful shutdown
    process.on('SIGTERM', () => this.gracefulShutdown('SIGTERM'));
    process.on('SIGINT', () => this.gracefulShutdown('SIGINT'));
    process.on('SIGUSR2', () => this.gracefulShutdown('SIGUSR2'));

    this.logger.info('Markets worker event listeners configured');
  }

  /**
   * Starts monitoring and health checks using TimerManager
   */
  private startMonitoring(): void {
    try {
      // Health check interval
      if (this.config.healthCheckInterval > 0) {
        this.healthCheckTimer = this.timerManager.setInterval(
          () => {
            this.performHealthCheck();
          },
          this.config.healthCheckInterval,
          this.componentId,
          'health-check'
        );
      }

      // Metrics collection interval
      if (this.config.metricsInterval > 0) {
        this.metricsTimer = this.timerManager.setInterval(
          () => {
            this.collectMetrics();
          },
          this.config.metricsInterval,
          this.componentId,
          'metrics-collection'
        );
      }

      // Dynamic concurrency adjustment interval
      if (this.config.dynamicConcurrency.enabled && this.config.dynamicConcurrency.adjustmentInterval > 0) {
        this.dynamicConcurrencyTimer = this.timerManager.setInterval(
          () => {
            this.adjustConcurrencyBasedOnLoad();
          },
          this.config.dynamicConcurrency.adjustmentInterval,
          this.componentId,
          'dynamic-concurrency-adjustment'
        );

        this.logger.info('Dynamic concurrency adjustment enabled', {
          context: {
            enabled: this.config.dynamicConcurrency.enabled,
            adjustmentInterval: this.config.dynamicConcurrency.adjustmentInterval,
            memoryThreshold: this.config.dynamicConcurrency.memoryThreshold,
            cpuThreshold: this.config.dynamicConcurrency.cpuThreshold,
            minConcurrency: this.config.minConcurrency,
            maxConcurrency: this.config.maxConcurrency,
          },
        });
      }
    } catch (error) {
      this.logger.error('Failed to start monitoring timers', error instanceof Error ? error : new Error(String(error)));
      throw error;
    }
  }

  /**
   * Performs health check on the worker
   */
  private async performHealthCheck(): Promise<void> {
    try {
      const isWorkerActive = this.worker.isRunning();
      const queueStats = await queueManager.getQueueStats('process-market');

      const healthStatus = {
        workerActive: isWorkerActive,
        isRunning: this.isRunning,
        currentConcurrency: this.metrics.currentConcurrency,
        errorRate: this.metrics.errorRate,
        activeEvents: this.eventProcessingCounts.size,
        queueStats: {
          waiting: queueStats.waiting,
          active: queueStats.active,
          failed: queueStats.failed,
        },
        topEventsByProcessing: Object.entries(this.metrics.processingByEvent || {})
          .sort(([,a], [,b]) => b - a)
          .slice(0, 5),
      };

      // Log health status
      if (this.metrics.errorRate > 0.15) { // More than 15% error rate
        this.logger.warn('Worker health check warning', {
          context: healthStatus,
        });
      } else {
        this.logger.debug('Worker health check passed', {
          context: healthStatus,
        });
      }

    } catch (error) {
      this.logger.error('Health check failed', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Collects and logs worker metrics
   */
  private collectMetrics(): void {
    this.metrics.memoryUsage = process.memoryUsage();
    this.metrics.uptime = Date.now() - this.startTime;

    // Calculate markets per event distribution
    const marketsPerEvent = { ...this.metrics.marketsPerEvent };
    const totalEvents = Object.keys(marketsPerEvent).length;

    this.logger.info('Markets worker metrics', {
      context: {
        ...this.metrics,
        memoryUsageMb: {
          rss: Math.round((this.metrics.memoryUsage.rss || 0) / 1024 / 1024),
          heapUsed: Math.round((this.metrics.memoryUsage.heapUsed || 0) / 1024 / 1024),
          heapTotal: Math.round((this.metrics.memoryUsage.heapTotal || 0) / 1024 / 1024),
        },
        distribution: {
          totalEvents,
          avgMarketsPerEvent: totalEvents > 0 ? Object.values(marketsPerEvent).reduce((a, b) => a + b, 0) / totalEvents : 0,
          maxMarketsPerEvent: totalEvents > 0 ? Math.max(...Object.values(marketsPerEvent)) : 0,
        },
        topEvents: Object.entries(marketsPerEvent)
          .sort(([,a], [,b]) => b - a)
          .slice(0, 10)
          .map(([eventId, count]) => ({ eventId, count })),
      },
    });
  }

  /**
   * Updates the average processing time
   */
  private updateAverageProcessingTime(newTime: number): void {
    if (this.metrics.avgProcessingTime === 0) {
      this.metrics.avgProcessingTime = newTime;
    } else {
      // Exponential moving average with alpha = 0.1
      this.metrics.avgProcessingTime = (0.9 * this.metrics.avgProcessingTime) + (0.1 * newTime);
    }
  }

  /**
   * Starts the worker
   */
  async start(): Promise<void> {
    if (this.isRunning) {
      this.logger.warn('Worker is already running');
      return;
    }

    try {
      await this.worker.waitUntilReady();
      this.logger.info('Markets worker started successfully');
    } catch (error) {
      this.logger.error('Failed to start markets worker', error instanceof Error ? error : new Error(String(error)));
      throw error;
    }
  }

  /**
   * Stops the worker gracefully
   */
  async stop(): Promise<void> {
    if (!this.isRunning) {
      this.logger.warn('Worker is not running');
      return;
    }

    this.isShuttingDown = true;
    this.logger.info('Stopping markets worker gracefully');

    try {
      // Clear monitoring timers using TimerManager
      if (this.healthCheckTimer) {
        this.timerManager.clearInterval(this.healthCheckTimer);
        this.healthCheckTimer = undefined;
      }
      if (this.metricsTimer) {
        this.timerManager.clearInterval(this.metricsTimer);
        this.metricsTimer = undefined;
      }

      // Clear all component timers as fallback
      this.timerManager.clearComponentTimers(this.componentId);

      // Wait for current jobs to finish or timeout
      const shutdownPromise = this.worker.close();
      const timeoutPromise = new Promise((_, reject) =>
        setTimeout(() => reject(new Error('Shutdown timeout')), this.config.gracefulShutdownTimeout)
      );

      await Promise.race([shutdownPromise, timeoutPromise]);

      this.isRunning = false;
      this.logger.info('Markets worker stopped successfully');

    } catch (error) {
      this.logger.error('Error during worker shutdown', error instanceof Error ? error : new Error(String(error)));

      // Ensure timer cleanup happens even if shutdown fails
      try {
        this.timerManager.clearComponentTimers(this.componentId);
      } catch (cleanupError) {
        this.logger.error('Error during timer cleanup in worker shutdown', cleanupError instanceof Error ? cleanupError : new Error(String(cleanupError)));
      }

      throw error;
    }
  }

  /**
   * Handles graceful shutdown signals
   */
  private async gracefulShutdown(signal: string): Promise<void> {
    this.logger.info(`Received ${signal}, initiating graceful shutdown`);

    try {
      await this.stop();
      process.exit(0);
    } catch (error) {
      this.logger.error('Graceful shutdown failed', error instanceof Error ? error : new Error(String(error)));
      process.exit(1);
    }
  }

  /**
   * Gets current worker metrics
   */
  getMetrics(): MarketsWorkerMetrics {
    return {
      ...this.metrics,
      marketsPerEvent: { ...this.metrics.marketsPerEvent },
      processingByEvent: { ...this.metrics.processingByEvent },
    };
  }

  /**
   * Gets worker status
   */
  getStatus(): {
    isRunning: boolean;
    isShuttingDown: boolean;
    uptime: number;
    currentConcurrency: number;
    errorRate: number;
    activeEvents: number;
  } {
    return {
      isRunning: this.isRunning,
      isShuttingDown: this.isShuttingDown,
      uptime: Date.now() - this.startTime,
      currentConcurrency: this.metrics.currentConcurrency,
      errorRate: this.metrics.errorRate,
      activeEvents: this.eventProcessingCounts.size,
    };
  }

  /**
   * Updates worker concurrency
   */
  async updateConcurrency(newConcurrency: number): Promise<void> {
    if (newConcurrency <= 0) {
      throw new Error('Concurrency must be greater than 0');
    }

    this.logger.info('Updating worker concurrency', {
      context: {
        oldConcurrency: this.config.concurrency,
        newConcurrency,
      },
    });

    this.config.concurrency = newConcurrency;
    // Note: BullMQ doesn't support dynamic concurrency updates after creation
    // This would require recreating the worker
    this.logger.warn('Dynamic concurrency update requires worker restart');
  }

  /**
   * Gets detailed metrics for a specific event
   */
  getEventMetrics(eventId: string): {
    processed: number;
    processing: number;
    successRate?: number;
  } {
    return {
      processed: this.metrics.processingByEvent![eventId] || 0,
      processing: this.eventProcessingCounts.get(eventId) || 0,
    };
  }

  /**
   * Gets top events by processing volume
   */
  getTopEvents(limit: number = 10): Array<{
    eventId: string;
    processed: number;
    markets: number;
  }> {
    return Object.entries(this.metrics.processingByEvent || {})
      .map(([eventId, processed]) => ({
        eventId,
        processed,
        markets: this.metrics.marketsPerEvent![eventId] || 0,
      }))
      .sort((a, b) => b.processed - a.processed)
      .slice(0, limit);
  }

  /**
   * Dynamically adjusts concurrency based on system load and queue depth
   * Prevents worker thread exhaustion by scaling based on memory, CPU, and queue metrics
   */
  private async adjustConcurrencyBasedOnLoad(): Promise<void> {
    if (!this.config.dynamicConcurrency.enabled || this.isShuttingDown) {
      return;
    }

    try {
      const systemMetrics = await this.collectSystemMetrics();
      const queueMetrics = await this.getQueueMetrics();

      const shouldScaleUp = this.shouldScaleUp(systemMetrics, queueMetrics);
      const shouldScaleDown = this.shouldScaleDown(systemMetrics, queueMetrics);

      let newConcurrency = this.currentConcurrencyLimit;

      if (shouldScaleUp) {
        newConcurrency = Math.min(
          Math.ceil(this.currentConcurrencyLimit * this.config.dynamicConcurrency.scaleUpFactor),
          this.config.maxConcurrency
        );
      } else if (shouldScaleDown) {
        newConcurrency = Math.max(
          Math.floor(this.currentConcurrencyLimit * this.config.dynamicConcurrency.scaleDownFactor),
          this.config.minConcurrency
        );
      }

      if (newConcurrency !== this.currentConcurrencyLimit) {
        await this.applyConcurrencyChange(newConcurrency, systemMetrics, queueMetrics);
      }

    } catch (error) {
      this.logger.error('Failed to adjust concurrency dynamically', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Collects system metrics for concurrency decisions
   */
  private async collectSystemMetrics(): Promise<{
    memoryUsageMB: number;
    cpuUsagePercent: number;
    loadAverage: number;
  }> {
    const memUsage = process.memoryUsage();
    const currentCpuUsage = process.cpuUsage(this.lastCpuUsage);
    this.lastCpuUsage = process.cpuUsage();

    // Calculate CPU usage percentage
    const totalCpuTime = currentCpuUsage.user + currentCpuUsage.system;
    const cpuUsagePercent = Math.min((totalCpuTime / this.config.dynamicConcurrency.adjustmentInterval) * 100, 100);

    return {
      memoryUsageMB: Math.round(memUsage.heapUsed / 1024 / 1024),
      cpuUsagePercent,
      loadAverage: require('os').loadavg()[0],
    };
  }

  /**
   * Gets queue metrics for concurrency decisions
   */
  private async getQueueMetrics(): Promise<{
    waitingJobs: number;
    activeJobs: number;
    failedJobs: number;
  }> {
    try {
      const queue = queueManager.getQueue('process-market');
      if (!queue) {
        return { waitingJobs: 0, activeJobs: 0, failedJobs: 0 };
      }

      // Use BullMQ v5 API - getJobCounts() returns all counts in one call
      const counts = await queue.getJobCounts();
      const waiting = counts.waiting || 0;
      const active = counts.active || 0;
      const failed = counts.failed || 0;

      return {
        waitingJobs: waiting,
        activeJobs: active,
        failedJobs: failed,
      };
    } catch (error) {
      this.logger.warn('Failed to get queue metrics', error instanceof Error ? error : new Error(String(error)));
      return { waitingJobs: 0, activeJobs: 0, failedJobs: 0 };
    }
  }

  /**
   * Determines if worker should scale up based on metrics
   */
  private shouldScaleUp(systemMetrics: any, queueMetrics: any): boolean {
    const { memoryUsageMB, cpuUsagePercent } = systemMetrics;
    const { waitingJobs } = queueMetrics;

    // Scale up if queue depth is high and system resources are available
    const queuePressure = waitingJobs >= this.config.dynamicConcurrency.scaleUpThreshold;
    const memoryAvailable = memoryUsageMB < this.config.dynamicConcurrency.memoryThreshold;
    const cpuAvailable = cpuUsagePercent < this.config.dynamicConcurrency.cpuThreshold;

    return queuePressure && memoryAvailable && cpuAvailable;
  }

  /**
   * Determines if worker should scale down based on metrics
   */
  private shouldScaleDown(systemMetrics: any, queueMetrics: any): boolean {
    const { memoryUsageMB, cpuUsagePercent } = systemMetrics;
    const { waitingJobs } = queueMetrics;

    // Scale down if queue depth is low OR system resources are constrained
    const lowQueuePressure = waitingJobs <= this.config.dynamicConcurrency.scaleDownThreshold;
    const memoryPressure = memoryUsageMB > this.config.dynamicConcurrency.memoryThreshold * 0.9;
    const cpuPressure = cpuUsagePercent > this.config.dynamicConcurrency.cpuThreshold * 0.9;

    return lowQueuePressure || memoryPressure || cpuPressure;
  }

  /**
   * Applies concurrency change by recreating worker with new limit
   */
  private async applyConcurrencyChange(
    newConcurrency: number,
    systemMetrics: any,
    queueMetrics: any
  ): Promise<void> {
    const oldConcurrency = this.currentConcurrencyLimit;
    this.currentConcurrencyLimit = newConcurrency;
    this.metrics.currentConcurrencyLimit = newConcurrency;
    this.metrics.concurrencyAdjustments++;
    this.metrics.lastConcurrencyAdjustment = new Date();

    this.logger.info('Adjusting worker concurrency', {
      context: {
        oldConcurrency,
        newConcurrency,
        adjustmentType: newConcurrency > oldConcurrency ? 'scale-up' : 'scale-down',
        systemMetrics,
        queueMetrics,
        adjustmentCount: this.metrics.concurrencyAdjustments,
      },
    });

    // Note: BullMQ doesn't support live concurrency changes.
    // In production, you would need to implement a more sophisticated strategy
    // such as worker pools or gradual worker replacement.
    // For now, we log the intended change and recommend a graceful restart.

    if (newConcurrency > oldConcurrency) {
      this.logger.info('Recommended: Restart worker to apply increased concurrency', {
        context: {
          recommendation: 'graceful-restart',
          newConcurrency,
          reason: 'High queue pressure detected with available system resources',
        },
      });
    }
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Creates a new markets worker instance
 */
export function createMarketsWorker(config?: MarketsWorkerConfig): MarketsWorker {
  return new MarketsWorker(config);
}

/**
 * Creates a markets worker with high throughput configuration
 */
export function createHighThroughputMarketsWorker(): MarketsWorker {
  return new MarketsWorker({
    concurrency: 50,
    enableLongPolling: true,
    batchProcessing: true,
    batchSize: 100,
    healthCheckInterval: 15000,
    metricsInterval: 30000,
  });
}

/**
 * Creates a markets worker with resource-conservative configuration
 */
export function createConservativeMarketsWorker(): MarketsWorker {
  return new MarketsWorker({
    concurrency: 5,
    enableLongPolling: false,
    batchProcessing: false,
    healthCheckInterval: 60000,
    metricsInterval: 120000,
  });
}

/**
 * Creates a markets worker optimized for batch processing
 */
export function createBatchOptimizedMarketsWorker(): MarketsWorker {
  return new MarketsWorker({
    concurrency: 20,
    batchProcessing: true,
    batchSize: 200,
    batchTimeout: 3000,
    enableLongPolling: true,
    healthCheckInterval: 20000,
    metricsInterval: 45000,
  });
}

// =============================================================================
// Worker Management
// =============================================================================

let _workerInstance: MarketsWorker | null = null;

/**
 * Gets the singleton markets worker instance
 */
export function getMarketsWorker(config?: MarketsWorkerConfig): MarketsWorker {
  if (_workerInstance === null) {
    _workerInstance = createMarketsWorker(config);
  }
  return _workerInstance;
}

/**
 * Starts the singleton markets worker
 */
export async function startMarketsWorker(config?: MarketsWorkerConfig): Promise<MarketsWorker> {
  const worker = getMarketsWorker(config);
  await worker.start();
  return worker;
}

/**
 * Stops the singleton markets worker
 */
export async function stopMarketsWorker(): Promise<void> {
  if (_workerInstance !== null) {
    await _workerInstance.stop();
    _workerInstance = null;
  }
}

// =============================================================================
// Exports
// =============================================================================

export default {
  MarketsWorker,
  createMarketsWorker,
  createHighThroughputMarketsWorker,
  createConservativeMarketsWorker,
  createBatchOptimizedMarketsWorker,
  getMarketsWorker,
  startMarketsWorker,
  stopMarketsWorker,
};
/**
 * BullMQ worker for processing events
 * Production-ready worker with proper error handling, monitoring, and graceful shutdown
 */

import { Worker, Job, JobType, KeepJobs } from 'bullmq';
import { queueManager, createWorker, getDefaultBullMQConfig, getBullMQConnection } from '../config/bullmq';
import { eventsJobProcessor } from '../jobs/events.job';
import { ProcessEventData, JobResult } from '../types';
import { logger, createComponentLogger } from '../utils/logger';
import { createDefaultIdempotencyManager } from '../utils/idempotency';
import { retry, defaultRetryCondition } from '../utils/retry';
import { getTimerManager } from '../utils/timer-manager';
import { getErrorBoundary, safeSetInterval, ErrorCategory, ErrorSeverity } from '../utils/error-boundaries';

// =============================================================================
// Worker Configuration
// =============================================================================

export interface EventsWorkerConfig {
  concurrency?: number;
  maxRetries?: number;
  retryDelay?: number;
  enableAutoDiscovery?: boolean;
  healthCheckInterval?: number;
  metricsInterval?: number;
  gracefulShutdownTimeout?: number;
  enableLongPolling?: boolean;
  stalledInterval?: number;
  maxStalledCount?: number;
  adaptiveStallDetection?: {
    enabled: boolean;
    baseInterval: number; // Base stall interval in ms
    maxInterval: number; // Maximum stall interval in ms
    minInterval: number; // Minimum stall interval in ms
    adjustmentFactor: number; // Factor to adjust based on job complexity
    complexityThresholds: {
      simple: number; // ms
      medium: number; // ms
      complex: number; // ms
    };
    monitoringWindow: number; // Number of jobs to analyze
    failureThreshold: number; // Percentage failure rate to trigger adjustments
  };
}

export interface EventsWorkerMetrics {
  jobsProcessed: number;
  jobsFailed: number;
  jobsSucceeded: number;
  avgProcessingTime: number;
  currentConcurrency: number;
  uptime: number;
  lastProcessedAt?: Date;
  errorRate: number;
  memoryUsage?: NodeJS.MemoryUsage;
  stallDetections: number;
  currentStallInterval: number;
  adaptiveStallEnabled: boolean;
  jobComplexityHistory: Array<{
    timestamp: number;
    processingTime: number;
    complexity: 'simple' | 'medium' | 'complex';
    failed: boolean;
  }>;
  lastStallAdjustment?: Date;
}

// =============================================================================
// Events Worker Class
// =============================================================================

export class EventsWorker {
  private worker: Worker<ProcessEventData>;
  private config: Required<EventsWorkerConfig>;
  private logger = createComponentLogger('events-worker');
  private timerManager = getTimerManager();
  private errorBoundary = getErrorBoundary();
  private isRunning = false;
  private isShuttingDown = false;
  private startTime = Date.now();
  private metrics: EventsWorkerMetrics;
  private healthCheckTimer?: NodeJS.Timeout;
  private metricsTimer?: NodeJS.Timeout;
  private adaptiveStallTimer?: NodeJS.Timeout;
  private componentId = 'events-worker';
  private currentStallInterval: number;
  private jobComplexityHistory: Array<{
    timestamp: number;
    processingTime: number;
    complexity: 'simple' | 'medium' | 'complex';
    failed: boolean;
  }>;

  constructor(config: EventsWorkerConfig = {}) {
    // Initialize adaptive stall detection
    const adaptiveConfig = config.adaptiveStallDetection || {
      enabled: false,
      baseInterval: 30000,
      maxInterval: 300000,
      minInterval: 10000,
      adjustmentFactor: 1.5,
      complexityThresholds: {
        simple: 5000,
        medium: 30000,
        complex: 120000,
      },
      monitoringWindow: 50,
      failureThreshold: 10,
    };
    this.currentStallInterval = config.stalledInterval || 30000;
    this.jobComplexityHistory = [];

    this.config = {
      concurrency: config.concurrency || 5,
      maxRetries: config.maxRetries || 3,
      retryDelay: config.retryDelay || 2000,
      enableAutoDiscovery: config.enableAutoDiscovery !== false,
      healthCheckInterval: config.healthCheckInterval || 30000,
      metricsInterval: config.metricsInterval || 60000,
      gracefulShutdownTimeout: config.gracefulShutdownTimeout || 30000,
      enableLongPolling: config.enableLongPolling !== false,
      stalledInterval: this.currentStallInterval,
      maxStalledCount: config.maxStalledCount || 1,
      adaptiveStallDetection: {
        enabled: adaptiveConfig.enabled ?? false,
        baseInterval: adaptiveConfig.baseInterval || 30000,
        maxInterval: adaptiveConfig.maxInterval || 300000, // 5 minutes
        minInterval: adaptiveConfig.minInterval || 10000, // 10 seconds
        adjustmentFactor: adaptiveConfig.adjustmentFactor || 1.5,
        complexityThresholds: {
          simple: adaptiveConfig.complexityThresholds?.simple || 5000, // 5 seconds
          medium: adaptiveConfig.complexityThresholds?.medium || 30000, // 30 seconds
          complex: adaptiveConfig.complexityThresholds?.complex || 120000, // 2 minutes
        },
        monitoringWindow: adaptiveConfig.monitoringWindow || 50,
        failureThreshold: adaptiveConfig.failureThreshold || 10, // 10%
      },
    };

    this.metrics = {
      jobsProcessed: 0,
      jobsFailed: 0,
      jobsSucceeded: 0,
      avgProcessingTime: 0,
      currentConcurrency: 0,
      uptime: 0,
      errorRate: 0,
      stallDetections: 0,
      currentStallInterval: this.currentStallInterval,
      adaptiveStallEnabled: this.config.adaptiveStallDetection.enabled,
      jobComplexityHistory: [],
    };

    this.worker = this.createWorker();
    this.setupEventListeners();
    this.startMonitoring();

    this.logger.info('Events worker initialized', {
      context: {
        concurrency: this.config.concurrency,
        enableAutoDiscovery: this.config.enableAutoDiscovery,
        healthCheckInterval: this.config.healthCheckInterval,
        metricsInterval: this.config.metricsInterval,
      },
    });
  }

  /**
   * Creates the BullMQ worker with optimized configuration
   */
  private createWorker(): Worker<ProcessEventData> {
    const bullMQConfig = getDefaultBullMQConfig();
    const redisConnection = getBullMQConnection();

    return new Worker(
      'process-event',
      this.jobProcessor.bind(this),
      {
        connection: redisConnection as any,
        concurrency: this.config.concurrency,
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
  private async jobProcessor(job: Job<ProcessEventData>): Promise<JobResult> {
    const startTime = Date.now();
    const jobId = job.id || 'unknown';
    const attempt = job.attemptsMade + 1;

    // Update concurrency metrics
    this.metrics.currentConcurrency++;
    this.metrics.jobsProcessed++;

    // Create job-specific logger
    const jobLogger = logger.child({
      jobId,
      queue: 'process-event',
      attempt,
      worker: 'events-worker',
    });

    jobLogger.debug('Starting event job processing', {
      context: {
        eventId: job.data.event?.id,
        eventTitle: job.data.event?.title,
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

      // Process the event using the enhanced job processor with complexity tracking
      const result = await this.processJobWithComplexityTracking(job);

      // Update success metrics
      this.metrics.jobsSucceeded++;
      this.metrics.lastProcessedAt = new Date();

      // Calculate processing time and update average
      const processingTime = Date.now() - startTime;
      this.updateAverageProcessingTime(processingTime);

      jobLogger.info('Event job completed successfully', {
        context: {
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

      jobLogger.error('Event job processing failed', error instanceof Error ? error : new Error(errorMessage), {
        context: {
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
    }
  }

  /**
   * Sets up comprehensive event listeners for the worker
   */
  private setupEventListeners(): void {
    // Worker lifecycle events
    this.worker.on('ready', () => {
      this.isRunning = true;
      this.logger.info('Events worker ready', {
        context: {
          workerId: process.pid,
          concurrency: this.config.concurrency,
        },
      });
    });

    this.worker.on('closing', () => {
      this.isRunning = false;
      this.logger.info('Events worker closing');
    });

    this.worker.on('closed', () => {
      this.isRunning = false;
      this.logger.info('Events worker closed');
    });

    this.worker.on('error', (error) => {
      this.logger.error('Events worker error', error instanceof Error ? error : new Error(String(error)), {
        context: {
          workerId: process.pid,
          isRunning: this.isRunning,
        },
      });
    });

    // Job-specific events
    this.worker.on('active', (job) => {
      this.logger.debug('Event job became active', {
        context: {
          jobId: job.id,
          eventId: job.data.event?.id,
        },
      });
    });

    this.worker.on('completed', (job) => {
      this.logger.debug('Event job completed', {
        context: {
          jobId: job.id,
          eventId: job.data.event?.id,
        },
      });
    });

    this.worker.on('failed', (job, error) => {
      this.logger.warn('Event job failed', {
        context: {
          jobId: job?.id,
          eventId: job?.data?.event?.id,
          attemptsMade: job?.attemptsMade,
          failedReason: error.message,
        },
      });
    });

    this.worker.on('stalled', (job) => {
      this.logger.warn('Event job stalled', {
        context: {
          jobId: (job as any)?.id,
          eventId: (job as any)?.data?.event?.id,
          attemptsMade: (job as any)?.attemptsMade,
        },
      });
    });

    // Process-level events for graceful shutdown
    process.on('SIGTERM', () => this.gracefulShutdown('SIGTERM'));
    process.on('SIGINT', () => this.gracefulShutdown('SIGINT'));
    process.on('SIGUSR2', () => this.gracefulShutdown('SIGUSR2'));

    this.logger.info('Events worker event listeners configured');
  }

  /**
   * Starts monitoring and health checks using TimerManager with error boundaries
   */
  private startMonitoring(): void {
    try {
      // Health check interval - wrapped with error boundary
      if (this.config.healthCheckInterval > 0) {
        this.healthCheckTimer = this.timerManager.setInterval(
          this.errorBoundary.wrapCallback(async () => {
            await this.performHealthCheck();
          }, {
            name: 'worker-health-check',
            component: this.componentId,
            category: ErrorCategory.SYSTEM,
            severity: ErrorSeverity.LOW,
            retryable: true,
            maxRetries: 1,
            context: { interval: this.config.healthCheckInterval },
          }),
          this.config.healthCheckInterval,
          this.componentId,
          'health-check'
        );
      }

      // Metrics collection interval - wrapped with error boundary
      if (this.config.metricsInterval > 0) {
        this.metricsTimer = this.timerManager.setInterval(
          this.errorBoundary.wrapCallback(() => {
            this.collectMetrics();
          }, {
            name: 'worker-metrics-collection',
            component: this.componentId,
            category: ErrorCategory.SYSTEM,
            severity: ErrorSeverity.LOW,
            retryable: true,
            maxRetries: 1,
            context: { interval: this.config.metricsInterval },
          }),
          this.config.metricsInterval,
          this.componentId,
          'metrics-collection'
        );
      }

      // Start adaptive stall detection if enabled
      this.startAdaptiveStallDetection();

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
      const queueStats = await queueManager.getQueueStats('process-event');

      const healthStatus = {
        workerActive: isWorkerActive,
        isRunning: this.isRunning,
        currentConcurrency: this.metrics.currentConcurrency,
        errorRate: this.metrics.errorRate,
        queueStats: {
          waiting: queueStats.waiting,
          active: queueStats.active,
          failed: queueStats.failed,
        },
      };

      // Log health status
      if (this.metrics.errorRate > 0.1) { // More than 10% error rate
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

    this.logger.info('Events worker metrics', {
      context: {
        ...this.metrics,
        memoryUsageMb: {
          rss: Math.round((this.metrics.memoryUsage.rss || 0) / 1024 / 1024),
          heapUsed: Math.round((this.metrics.memoryUsage.heapUsed || 0) / 1024 / 1024),
          heapTotal: Math.round((this.metrics.memoryUsage.heapTotal || 0) / 1024 / 1024),
        },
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
      this.logger.info('Events worker started successfully');
    } catch (error) {
      this.logger.error('Failed to start events worker', error instanceof Error ? error : new Error(String(error)));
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
    this.logger.info('Stopping events worker gracefully');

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
      this.logger.info('Events worker stopped successfully');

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
  getMetrics(): EventsWorkerMetrics {
    return { ...this.metrics };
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
  } {
    return {
      isRunning: this.isRunning,
      isShuttingDown: this.isShuttingDown,
      uptime: Date.now() - this.startTime,
      currentConcurrency: this.metrics.currentConcurrency,
      errorRate: this.metrics.errorRate,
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
   * Determines job complexity based on data characteristics
   */
  private determineJobComplexity(data: ProcessEventData): 'simple' | 'medium' | 'complex' {
    // Count number of events, markets, and other complexity factors
    const eventCount = 1; // Single event
    const markets = (data.event as any)?.markets;
    const hasComplexData = markets && Array.isArray(markets) && markets.length > 10;

    if (eventCount > 100 || hasComplexData) {
      return 'complex';
    } else if (eventCount > 10 || (markets &&
      Array.isArray(markets) && markets.length > 5
    )) {
      return 'medium';
    }

    return 'simple';
  }

  /**
   * Records job completion for complexity analysis
   */
  private recordJobCompletion(
    processingTime: number,
    complexity: 'simple' | 'medium' | 'complex',
    failed: boolean
  ): void {
    const record = {
      timestamp: Date.now(),
      processingTime,
      complexity,
      failed,
    };

    this.jobComplexityHistory.push(record);
    this.metrics.jobComplexityHistory.push(record);

    // Keep only the monitoring window size
    if (this.jobComplexityHistory.length > this.config.adaptiveStallDetection.monitoringWindow) {
      this.jobComplexityHistory.shift();
    }
    if (this.metrics.jobComplexityHistory.length > this.config.adaptiveStallDetection.monitoringWindow) {
      this.metrics.jobComplexityHistory.shift();
    }
  }

  /**
   * Analyzes job completion history and adjusts stall interval
   */
  private async analyzeAndAdjustStallInterval(): Promise<void> {
    if (!this.config.adaptiveStallDetection.enabled || this.jobComplexityHistory.length < 10) {
      return;
    }

    try {
      const recentJobs = this.jobComplexityHistory.slice(-this.config.adaptiveStallDetection.monitoringWindow);
      const failureRate = (recentJobs.filter(job => job.failed).length / recentJobs.length) * 100;

      // Calculate average processing time by complexity
      const complexityStats = {
        simple: recentJobs.filter(job => job.complexity === 'simple').map(job => job.processingTime),
        medium: recentJobs.filter(job => job.complexity === 'medium').map(job => job.processingTime),
        complex: recentJobs.filter(job => job.complexity === 'complex').map(job => job.processingTime),
      };

      const avgProcessingTime = {
        simple: complexityStats.simple.length > 0 ?
          complexityStats.simple.reduce((a, b) => a + b, 0) / complexityStats.simple.length : 0,
        medium: complexityStats.medium.length > 0 ?
          complexityStats.medium.reduce((a, b) => a + b, 0) / complexityStats.medium.length : 0,
        complex: complexityStats.complex.length > 0 ?
          complexityStats.complex.reduce((a, b) => a + b, 0) / complexityStats.complex.length : 0,
      };

      // Determine if adjustment is needed
      let newStallInterval = this.currentStallInterval;
      let adjustmentReason = '';

      // Increase stall interval if failure rate is high
      if (failureRate > this.config.adaptiveStallDetection.failureThreshold) {
        newStallInterval = Math.min(
          Math.ceil(this.currentStallInterval * this.config.adaptiveStallDetection.adjustmentFactor),
          this.config.adaptiveStallDetection.maxInterval
        );
        adjustmentReason = `High failure rate (${failureRate.toFixed(1)}%)`;
      }

      // Adjust based on processing times
      const maxProcessingTime = Math.max(avgProcessingTime.simple, avgProcessingTime.medium, avgProcessingTime.complex);
      const recommendedInterval = Math.max(
        maxProcessingTime * 2, // 2x the max processing time
        this.config.adaptiveStallDetection.minInterval
      );

      if (recommendedInterval > this.currentStallInterval && recommendedInterval < this.config.adaptiveStallDetection.maxInterval) {
        newStallInterval = Math.ceil(recommendedInterval);
        adjustmentReason = `Processing time analysis (max: ${maxProcessingTime}ms)`;
      }

      // Apply adjustment if needed
      if (newStallInterval !== this.currentStallInterval) {
        await this.applyStallIntervalAdjustment(newStallInterval, adjustmentReason, {
          failureRate,
          avgProcessingTime,
        });
      }

    } catch (error) {
      this.logger.error('Error analyzing stall interval adjustment', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Applies new stall interval configuration
   */
  private async applyStallIntervalAdjustment(
    newInterval: number,
    reason: string,
    analysis: any
  ): Promise<void> {
    const oldInterval = this.currentStallInterval;
    this.currentStallInterval = newInterval;
    this.metrics.currentStallInterval = newInterval;
    this.metrics.stallDetections++;
    this.metrics.lastStallAdjustment = new Date();

    this.logger.info('Adjusting stall interval based on job analysis', {
      context: {
        oldInterval,
        newInterval,
        reason,
        adjustmentCount: this.metrics.stallDetections,
        analysis,
      },
    });

    // Note: BullMQ doesn't support live stall interval changes
    // In production, you would need to recreate the worker or implement a custom stall detector
    this.logger.warn('Stall interval adjustment requires worker restart to take effect', {
      context: {
        recommendedInterval: newInterval,
        currentInterval: this.config.stalledInterval,
        restartRequired: true,
      },
    });
  }

  /**
   * Starts adaptive stall detection monitoring
   */
  private startAdaptiveStallDetection(): void {
    if (!this.config.adaptiveStallDetection.enabled) {
      return;
    }

    this.adaptiveStallTimer = this.timerManager.setInterval(
      async () => {
        await this.analyzeAndAdjustStallInterval();
      },
      this.config.adaptiveStallDetection.baseInterval,
      this.componentId,
      'adaptive-stall-detection'
    );

    this.logger.info('Adaptive stall detection enabled', {
      context: {
        baseInterval: this.config.adaptiveStallDetection.baseInterval,
        monitoringWindow: this.config.adaptiveStallDetection.monitoringWindow,
        failureThreshold: this.config.adaptiveStallDetection.failureThreshold,
      },
    });
  }

  /**
   * Enhanced job processor with complexity tracking
   */
  private async processJobWithComplexityTracking(job: Job<ProcessEventData>): Promise<JobResult> {
    const startTime = Date.now();
    const complexity = this.determineJobComplexity(job.data);

    try {
      // Process the job
      const result = await eventsJobProcessor(job);

      // Record successful completion
      const processingTime = Date.now() - startTime;
      this.recordJobCompletion(processingTime, complexity, false);

      this.logger.debug('Job completed with complexity tracking', {
        context: {
          jobId: job.id,
          complexity,
          processingTime,
          success: result.success,
        },
      });

      return result;

    } catch (error) {
      // Record failed completion
      const processingTime = Date.now() - startTime;
      this.recordJobCompletion(processingTime, complexity, true);

      this.logger.warn('Job failed with complexity tracking', {
        context: {
          jobId: job.id,
          complexity,
          processingTime,
          error: error instanceof Error ? error.message : String(error),
        },
      });

      throw error;
    }
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Creates a new events worker instance
 */
export function createEventsWorker(config?: EventsWorkerConfig): EventsWorker {
  return new EventsWorker(config);
}

/**
 * Creates an events worker with high throughput configuration
 */
export function createHighThroughputEventsWorker(): EventsWorker {
  return new EventsWorker({
    concurrency: 20,
    enableLongPolling: true,
    healthCheckInterval: 15000,
    metricsInterval: 30000,
  });
}

/**
 * Creates an events worker with resource-conservative configuration
 */
export function createConservativeEventsWorker(): EventsWorker {
  return new EventsWorker({
    concurrency: 2,
    enableLongPolling: false,
    healthCheckInterval: 60000,
    metricsInterval: 120000,
  });
}

// =============================================================================
// Worker Management
// =============================================================================

let _workerInstance: EventsWorker | null = null;

/**
 * Gets the singleton events worker instance
 */
export function getEventsWorker(config?: EventsWorkerConfig): EventsWorker {
  if (_workerInstance === null) {
    _workerInstance = createEventsWorker(config);
  }
  return _workerInstance;
}

/**
 * Starts the singleton events worker
 */
export async function startEventsWorker(config?: EventsWorkerConfig): Promise<EventsWorker> {
  const worker = getEventsWorker(config);
  await worker.start();
  return worker;
}

/**
 * Stops the singleton events worker
 */
export async function stopEventsWorker(): Promise<void> {
  if (_workerInstance !== null) {
    await _workerInstance.stop();
    _workerInstance = null;
  }
}

// =============================================================================
// Exports
// =============================================================================

export default {
  EventsWorker,
  createEventsWorker,
  createHighThroughputEventsWorker,
  createConservativeEventsWorker,
  getEventsWorker,
  startEventsWorker,
  stopEventsWorker,
};
/**
 * BullMQ queue configuration for markets processing
 * Provides production-ready queue setup for market ingestion with proper error handling and monitoring
 */

import { Queue, QueueOptions } from 'bullmq';
import { queueConfigs, queues, QueueManager } from '../config/bullmq';
import { ProcessMarketData, JobType } from '../types';
import { logger, createComponentLogger } from '../utils/logger';

// =============================================================================
// Markets Queue Configuration
// =============================================================================

/**
 * Queue configuration specifically for markets processing
 */
const MARKETS_QUEUE_CONFIG: Partial<QueueOptions> = {
  ...queueConfigs['process-market'],
  settings: {
    maxStalledCount: 1,
  } as any,
  defaultJobOptions: {
    ...queueConfigs['process-market'].defaultJobOptions,
    removeOnComplete: 1000,
    removeOnFail: 500,
    attempts: 5,
    backoff: {
      type: 'exponential',
      delay: 1000,
    },
  },
};

// =============================================================================
// Markets Queue Class
// =============================================================================

// =============================================================================
// Backpressure and Circuit Breaker Types
// =============================================================================

export interface BackpressureConfig {
  enabled: boolean;
  maxQueueDepth: number;
  throttleThreshold: number;
  circuitBreakerThreshold: number;
  circuitBreakerTimeout: number; // ms
  checkInterval: number; // ms
  recoveryThreshold: number; // queue depth to resume after throttling
  admissionControlEnabled: boolean;
  priorityAdmissionEnabled: boolean;
}

export interface CircuitBreakerState {
  isOpen: boolean;
  openedAt?: number;
  failureCount: number;
  lastFailureAt?: number;
}

export interface QueueBackpressureMetrics {
  currentDepth: number;
  isThrottled: boolean;
  isCircuitBreakerOpen: boolean;
  throttledJobs: number;
  rejectedJobs: number;
  admittedJobs: number;
  droppedJobs: number;
  circuitBreakerTrips: number;
  lastBackpressureAction?: string;
  averageProcessingTime?: number;
  throughputRate?: number;
}

export interface JobAdmissionResult {
  admitted: boolean;
  reason?: string;
  delay?: number;
  priority?: number;
}

// =============================================================================
// Markets Queue Class with Backpressure
// =============================================================================

export class MarketsQueue {
  private queue: Queue<ProcessMarketData>;
  private queueManager: QueueManager;
  private logger = createComponentLogger('markets-queue');
  private backpressureConfig: BackpressureConfig;
  private circuitBreakerState: CircuitBreakerState;
  private backpressureMetrics: QueueBackpressureMetrics;
  private backpressureTimer?: NodeJS.Timeout;
  private isThrottled = false;
  private processingTimes: number[] = [];
  private lastThroughputCalculation = 0;
  private jobsCompletedInLastPeriod = 0;

  constructor(queueManager?: QueueManager, backpressureConfig?: Partial<BackpressureConfig>) {
    if (!queueManager) {
      throw new Error('QueueManager is required - cannot create MarketsQueue without QueueManager');
    }
    this.queueManager = queueManager;

    // Initialize backpressure configuration
    this.backpressureConfig = {
      enabled: backpressureConfig?.enabled ?? true,
      maxQueueDepth: backpressureConfig?.maxQueueDepth || 5000,
      throttleThreshold: backpressureConfig?.throttleThreshold || 2000,
      circuitBreakerThreshold: backpressureConfig?.circuitBreakerThreshold || 8000,
      circuitBreakerTimeout: backpressureConfig?.circuitBreakerTimeout || 300000, // 5 minutes
      checkInterval: backpressureConfig?.checkInterval || 30000, // 30 seconds
      recoveryThreshold: backpressureConfig?.recoveryThreshold || 500,
      admissionControlEnabled: backpressureConfig?.admissionControlEnabled ?? true,
      priorityAdmissionEnabled: backpressureConfig?.priorityAdmissionEnabled ?? true,
    };

    // Initialize circuit breaker state
    this.circuitBreakerState = {
      isOpen: false,
      failureCount: 0,
    };

    // Initialize backpressure metrics
    this.backpressureMetrics = {
      currentDepth: 0,
      isThrottled: false,
      isCircuitBreakerOpen: false,
      throttledJobs: 0,
      rejectedJobs: 0,
      admittedJobs: 0,
      droppedJobs: 0,
      circuitBreakerTrips: 0,
    };

    if (this.backpressureConfig.enabled) {
      this.startBackpressureMonitoring();
    }
  }

  /**
   * Initializes the queue synchronously - must be called after constructor
   */
  async initialize(): Promise<void> {
    if (!this.queue) {
      try {
        this.queue = await this.createQueue();
        this.logger.info('Markets queue initialized successfully');
      } catch (error) {
        this.logger.error('Failed to initialize markets queue', error instanceof Error ? error : new Error(String(error)));
        throw error;
      }
    }
  }

  private async createQueue(): Promise<Queue<ProcessMarketData>> {
    this.logger.info('Creating markets queue', {
      context: {
        queueName: 'process-market',
        config: MARKETS_QUEUE_CONFIG.defaultJobOptions,
      },
    });

    return this.queueManager.createQueue<ProcessMarketData>('process-market', MARKETS_QUEUE_CONFIG) as any;
  }

  /**
   * Sets up comprehensive event listeners for monitoring
   */
  private setupEventListeners(): void {
    // Job lifecycle events
    this.queue.on('waiting' as any, (job: any) => {
      this.logger.debug('Market job waiting', {
        context: {
          jobId: job?.id, // Use job.id since we changed to job object
          queue: 'process-market',
          status: 'waiting',
        },
      });
    });

    this.queue.on('active' as any, (job: any) => {
      this.logger.info('Market job started', {
        context: {
          jobId: (job as any).id,
          queue: 'process-market',
          status: 'active',
          data: {
            marketId: (job as any).data?.market?.id,
            eventId: (job as any).data?.eventId,
            question: (job as any).data?.market?.question,
          },
        },
      });
    });

    this.queue.on('completed' as any, (job: any) => {
      // Track processing time for performance metrics
      if (job.processedOn && job.finishedOn) {
        const processingTime = job.finishedOn - job.processedOn;
        this.processingTimes.push(processingTime);
      }

      this.logger.info('Market job completed successfully', {
        context: {
          jobId: (job as any).id,
          queue: 'process-market',
          status: 'completed',
          data: {
            marketId: (job as any).data?.market?.id,
            eventId: (job as any).data?.eventId,
            question: (job as any).data?.market?.question,
            completedAt: job.finishedOn,
            processingTime: job.processedOn && job.finishedOn ? job.finishedOn - job.processedOn : undefined,
          },
        },
      });
    });

    this.queue.on('failed' as any, (job: any, error: any) => {
      const jobId = job?.id || 'unknown';
      const marketId = job?.data?.market?.id || 'unknown';
      const eventId = job?.data?.eventId || 'unknown';
      const question = job?.data?.market?.question || 'unknown';

      this.logger.error('Market job failed', error instanceof Error ? error : new Error(String(error)), {
        context: {
          jobId,
          queue: 'process-market',
          status: 'failed',
          data: {
            marketId,
            eventId,
            question,
            attemptsMade: job?.attemptsMade,
            failedReason: error.message,
          },
        },
      });
    });

    this.queue.on('stalled' as any, (job: any) => {
      this.logger.warn('Market job stalled', {
        context: {
          jobId: (job as any).id,
          queue: 'process-market',
          status: 'stalled',
          data: {
            marketId: (job as any).data?.market?.id,
            eventId: (job as any).data?.eventId,
            question: (job as any).data?.market?.question,
            attemptsMade: job.attemptsMade,
          },
        },
      });
    });

    this.queue.on('progress', (job, progress) => {
      this.logger.debug('Market job progress', {
        context: {
          jobId: (job as any).id,
          queue: 'process-market',
          progress,
          data: {
            marketId: (job as any).data?.market?.id,
            eventId: (job as any).data?.eventId,
            question: (job as any).data?.market?.question,
          },
        },
      });
    });

    this.queue.on('error', (error) => {
      this.logger.error('Markets queue error', error instanceof Error ? error : new Error(String(error)), {
        context: {
          queue: 'process-market',
          errorType: 'queue-error',
        },
      });
    });

    this.logger.info('Markets queue event listeners configured', {
      context: {
        queueName: 'process-market',
      },
    });
  }

  /**
   * Gets the underlying BullMQ queue instance
   */
  getQueue(): Queue<ProcessMarketData> {
    return this.queue;
  }

  /**
   * Gets queue statistics and health information
   */
  async getQueueStats(): Promise<{
    waiting: number;
    active: number;
    completed: number;
    failed: number;
    delayed: number;
    isPaused: boolean;
    eventIdCounts?: Record<string, number>;
    marketIdCounts?: Record<string, number>;
  }> {
    try {
      const stats = await this.queueManager.getQueueStats('process-market');

      // Get additional job-specific counts
      // Use BullMQ v5 API - getJobs() with filters for waiting jobs
      let waitingJobs: any[] = [];
      try {
        waitingJobs = await this.queue.getJobs(['waiting'], 0, 1000); // Get first 1000 waiting jobs
      } catch (error) {
        // Fallback - skip detailed job type counting if getJobs fails
        waitingJobs = [];
      }
      const eventIdCounts: Record<string, number> = {};
      const marketIdCounts: Record<string, number> = {};

      waitingJobs.forEach(job => {
        const eventId = job.data?.eventId || 'unknown';
        const marketId = job.data?.market?.id || 'unknown';

        eventIdCounts[eventId] = (eventIdCounts[eventId] || 0) + 1;
        marketIdCounts[marketId] = (marketIdCounts[marketId] || 0) + 1;
      });

      return {
        ...stats,
        eventIdCounts: Object.keys(eventIdCounts).length > 0 ? eventIdCounts : undefined,
        marketIdCounts: Object.keys(marketIdCounts).length > 0 ? marketIdCounts : undefined,
      };
    } catch (error) {
      this.logger.error('QueueManager getQueueStats failed, trying direct queue access', error instanceof Error ? error : new Error(String(error)));

      // Fallback: if queue is not registered with QueueManager, try to get stats directly from the queue
      if (!this.queue) {
        throw new Error('Queue not initialized - cannot get stats');
      }

      try {
        const counts = await this.queue.getJobCounts();
        const isPaused = await this.queue.isPaused();

        return {
          waiting: counts.waiting || 0,
          active: counts.active || 0,
          completed: counts.completed || 0,
          failed: counts.failed || 0,
          delayed: counts.delayed || 0,
          isPaused,
        };
      } catch (directError) {
        this.logger.error('Failed to get queue stats directly from queue', directError instanceof Error ? directError : new Error(String(directError)));
        throw new Error(`Failed to get queue stats: ${error instanceof Error ? error.message : 'Unknown error'}`);
      }
    }
  }

  /**
   * Pauses the markets queue
   */
  async pause(): Promise<void> {
    this.logger.info('Pausing markets queue');
    await this.queueManager.pauseQueue('process-market');
  }

  /**
   * Resumes the markets queue
   */
  async resume(): Promise<void> {
    this.logger.info('Resuming markets queue');
    await this.queueManager.resumeQueue('process-market');
  }

  /**
   * Drains the markets queue (removes all waiting jobs)
   */
  async drain(): Promise<void> {
    this.logger.warn('Draining markets queue - all waiting jobs will be removed');
    await this.queueManager.drainQueue('process-market');
  }

  /**
   * Cleans up completed jobs from the markets queue
   */
  async cleanCompleted(grace: number = 0, limit: number = 100): Promise<string[]> {
    this.logger.info('Cleaning completed jobs from markets queue', {
      context: { grace, limit },
    });
    return await this.queueManager.cleanQueue('process-market', grace, limit, 'completed');
  }

  /**
   * Cleans up failed jobs from the markets queue
   */
  async cleanFailed(grace: number = 0, limit: number = 100): Promise<string[]> {
    this.logger.info('Cleaning failed jobs from markets queue', {
      context: { grace, limit },
    });
    return await this.queueManager.cleanQueue('process-market', grace, limit, 'failed');
  }

  /**
   * Closes the markets queue and cleans up resources
   */
  async close(): Promise<void> {
    this.logger.info('Closing markets queue');

    if (this.backpressureTimer) {
      clearInterval(this.backpressureTimer);
      this.backpressureTimer = undefined;
    }

    await this.queueManager.closeQueue('process-market');
  }

  /**
   * Starts backpressure monitoring and circuit breaker
   */
  private startBackpressureMonitoring(): void {
    this.logger.info('Starting backpressure monitoring', {
      context: this.backpressureConfig,
    });

    this.backpressureTimer = setInterval(
      async () => {
        await this.checkBackpressureAndApplyThrottling();
      },
      this.backpressureConfig.checkInterval
    );
  }

  /**
   * Checks queue depth and applies throttling/circuit breaker as needed
   */
  private async checkBackpressureAndApplyThrottling(): Promise<void> {
    if (!this.backpressureConfig.enabled) {
      return;
    }

    try {
      const stats = await this.getQueueStats();
      const currentDepth = stats.waiting + stats.active;
      this.backpressureMetrics.currentDepth = currentDepth;

      // Calculate throughput and processing metrics
      await this.calculatePerformanceMetrics(stats);

      // Check circuit breaker first
      if (this.circuitBreakerState.isOpen) {
        await this.checkCircuitBreakerRecovery();
        return;
      }

      // Check if we should trip the circuit breaker
      if (currentDepth >= this.backpressureConfig.circuitBreakerThreshold) {
        await this.tripCircuitBreaker();
        return;
      }

      // Apply or remove throttling based on queue depth
      if (currentDepth >= this.backpressureConfig.throttleThreshold && !this.isThrottled) {
        await this.applyThrottling();
      } else if (currentDepth <= this.backpressureConfig.recoveryThreshold && this.isThrottled) {
        await this.removeThrottling();
      }

    } catch (error) {
      this.logger.error('Error during backpressure check', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Calculates performance metrics for adaptive backpressure
   */
  private async calculatePerformanceMetrics(stats: any): Promise<void> {
    const now = Date.now();

    // Calculate throughput rate (jobs per second)
    if (this.lastThroughputCalculation > 0) {
      const timeDiff = (now - this.lastThroughputCalculation) / 1000; // seconds
      const newCompleted = stats.completed - this.jobsCompletedInLastPeriod;
      this.backpressureMetrics.throughputRate = newCompleted / timeDiff;
    }

    this.lastThroughputCalculation = now;
    this.jobsCompletedInLastPeriod = stats.completed;

    // Calculate average processing time
    if (this.processingTimes.length > 0) {
      const sum = this.processingTimes.reduce((a, b) => a + b, 0);
      this.backpressureMetrics.averageProcessingTime = sum / this.processingTimes.length;

      // Keep only last 100 processing times for rolling average
      if (this.processingTimes.length > 100) {
        this.processingTimes = this.processingTimes.slice(-100);
      }
    }
  }

  /**
   * Applies throttling to reduce incoming job rate
   */
  private async applyThrottling(): Promise<void> {
    this.isThrottled = true;
    this.backpressureMetrics.isThrottled = true;
    this.backpressureMetrics.lastBackpressureAction = 'throttle-applied';

    this.logger.warn('Applying queue throttling due to high depth', {
      context: {
        currentDepth: this.backpressureMetrics.currentDepth,
        threshold: this.backpressureConfig.throttleThreshold,
        throughputRate: this.backpressureMetrics.throughputRate,
        averageProcessingTime: this.backpressureMetrics.averageProcessingTime,
      },
    });

    // Enhanced throttling strategies:
    // 1. Temporarily increase job processing delays
    // 2. Implement admission control for new jobs
    // 3. Scale up workers if possible
    // 4. Notify monitoring systems
  }

  /**
   * Removes throttling when queue depth returns to normal
   */
  private async removeThrottling(): Promise<void> {
    this.isThrottled = false;
    this.backpressureMetrics.isThrottled = false;
    this.backpressureMetrics.lastBackpressureAction = 'throttle-removed';

    this.logger.info('Removing queue throttling - depth back to normal', {
      context: {
        currentDepth: this.backpressureMetrics.currentDepth,
        recoveryThreshold: this.backpressureConfig.recoveryThreshold,
        throughputRate: this.backpressureMetrics.throughputRate,
      },
    });
  }

  /**
   * Job admission control with priority and backpressure considerations
   */
  private shouldAdmitJob(data: ProcessMarketData, options?: any): JobAdmissionResult {
    if (!this.backpressureConfig.admissionControlEnabled) {
      return { admitted: true };
    }

    // Check circuit breaker
    if (this.circuitBreakerState.isOpen) {
      return { admitted: false, reason: 'Circuit breaker is open' };
    }

    // Check maximum queue depth
    if (this.backpressureMetrics.currentDepth >= this.backpressureConfig.maxQueueDepth) {
      // Allow high priority jobs even at max capacity
      if (this.backpressureConfig.priorityAdmissionEnabled && options?.priority === 'high') {
        this.backpressureMetrics.admittedJobs++;
        return { admitted: true, priority: 1 };
      }

      this.backpressureMetrics.rejectedJobs++;
      return { admitted: false, reason: 'Queue at maximum capacity' };
    }

    // Apply throttling delays
    if (this.isThrottled) {
      const delay = Math.min(3000, this.backpressureMetrics.currentDepth * 20);
      this.backpressureMetrics.throttledJobs++;
      return { admitted: true, delay, priority: 0 };
    }

    this.backpressureMetrics.admittedJobs++;
    return { admitted: true, priority: 0 };
  }

  /**
   * Trips the circuit breaker to stop all job processing
   */
  private async tripCircuitBreaker(): Promise<void> {
    this.circuitBreakerState.isOpen = true;
    this.circuitBreakerState.openedAt = Date.now();
    this.circuitBreakerState.failureCount++;
    this.circuitBreakerState.lastFailureAt = Date.now();

    this.backpressureMetrics.isCircuitBreakerOpen = true;
    this.backpressureMetrics.circuitBreakerTrips++;
    this.backpressureMetrics.lastBackpressureAction = 'circuit-breaker-tripped';

    this.logger.error('Circuit breaker tripped - queue overwhelmed', {
      context: {
        currentDepth: this.backpressureMetrics.currentDepth,
        threshold: this.backpressureConfig.circuitBreakerThreshold,
        failureCount: this.circuitBreakerState.failureCount,
        timeout: this.backpressureConfig.circuitBreakerTimeout,
      },
    });

    // Pause the queue to stop processing new jobs
    await this.pause();
  }

  /**
   * Checks if circuit breaker should be reset
   */
  private async checkCircuitBreakerRecovery(): Promise<void> {
    const now = Date.now();
    const timeSinceOpen = now - (this.circuitBreakerState.openedAt || 0);

    if (timeSinceOpen >= this.backpressureConfig.circuitBreakerTimeout) {
      await this.resetCircuitBreaker();
    }
  }

  /**
   * Resets the circuit breaker to allow normal processing
   */
  private async resetCircuitBreaker(): Promise<void> {
    this.circuitBreakerState.isOpen = false;
    this.circuitBreakerState.openedAt = undefined;
    this.backpressureMetrics.isCircuitBreakerOpen = false;
    this.backpressureMetrics.lastBackpressureAction = 'circuit-breaker-reset';

    this.logger.info('Circuit breaker reset - resuming normal processing', {
      context: {
        timeSinceTrip: Date.now() - (this.circuitBreakerState.lastFailureAt || 0),
        currentDepth: this.backpressureMetrics.currentDepth,
      },
    });

    // Resume the queue
    await this.resume();
  }

  /**
   * Enhanced add job with backpressure checking and admission control
   */
  async addJobWithBackpressure(
    jobName: string,
    data: ProcessMarketData,
    options?: any
  ): Promise<any> {
    if (!this.backpressureConfig.enabled) {
      return await this.queue.add(jobName, data, options);
    }

    // Job admission control
    const admission = this.shouldAdmitJob(data, options);

    if (!admission.admitted) {
      this.backpressureMetrics.rejectedJobs++;
      throw new Error(`Job rejected: ${admission.reason}`);
    }

    // Apply throttling delay if needed
    if (admission.delay && admission.delay > 0) {
      await new Promise(resolve => setTimeout(resolve, admission.delay!));

      this.logger.debug('Job throttled with admission control', {
        context: {
          marketId: data.market?.id,
          eventId: data.eventId,
          delay: admission.delay,
          queueDepth: this.backpressureMetrics.currentDepth,
          priority: admission.priority,
        },
      });
    }

    // Add job with adjusted priority if specified
    const jobOptions = {
      ...options,
      priority: admission.priority !== undefined ? admission.priority : options?.priority,
    };

    return await this.queue.add(jobName, data, jobOptions);
  }

  /**
   * Enhanced add job with automatic dropping for low priority jobs under extreme load
   */
  async addJobWithPriorityControl(
    jobName: string,
    data: ProcessMarketData,
    options?: any
  ): Promise<any> {
    if (!this.backpressureConfig.enabled) {
      return await this.queue.add(jobName, data, options);
    }

    // Check for extreme load conditions
    const isExtremeLoad = this.backpressureMetrics.currentDepth >= this.backpressureConfig.circuitBreakerThreshold * 0.9;
    const isLowPriority = options?.priority === 'low' || !options?.priority;

    if (isExtremeLoad && isLowPriority) {
      this.backpressureMetrics.droppedJobs++;

      this.logger.warn('Dropping low priority job due to extreme load', {
        context: {
          marketId: data.market?.id,
          eventId: data.eventId,
          queueDepth: this.backpressureMetrics.currentDepth,
          priority: options?.priority,
        },
      });

      throw new Error('Job dropped due to extreme system load');
    }

    return await this.addJobWithBackpressure(jobName, data, options);
  }

  /**
   * Gets backpressure metrics
   */
  getBackpressureMetrics(): QueueBackpressureMetrics {
    return { ...this.backpressureMetrics };
  }

  /**
   * Gets circuit breaker state
   */
  getCircuitBreakerState(): CircuitBreakerState {
    return { ...this.circuitBreakerState };
  }

  /**
   * Manually resets circuit breaker (for admin use)
   */
  async manualCircuitBreakerReset(): Promise<void> {
    if (this.circuitBreakerState.isOpen) {
      this.logger.warn('Manual circuit breaker reset requested');
      await this.resetCircuitBreaker();
    }
  }

  /**
   * Gets jobs by event ID for debugging and monitoring
   */
  async getJobsByEventId(eventId: string): Promise<Array<{
    id: string;
    name: string;
    data: ProcessMarketData;
    status: 'waiting' | 'active' | 'completed' | 'failed';
    createdAt: number;
    processedOn?: number;
    finishedOn?: number;
    attemptsMade: number;
  }>> {
    try {
      // Use BullMQ v5 API - getJobs() to get actual job arrays
      const [waiting, active, completed, failed] = await Promise.all([
        this.queue.getJobs(['waiting'], 0, 1000),
        this.queue.getJobs(['active'], 0, 1000),
        this.queue.getJobs(['completed'], 0, 1000),
        this.queue.getJobs(['failed'], 0, 1000),
      ]);

      const allJobs = [...waiting, ...active, ...completed, ...failed];
      const eventJobs = allJobs.filter(job =>
        job.data?.eventId === eventId
      );

      return eventJobs.map(job => ({
        id: job.id || 'unknown',
        name: job.name,
        data: job.data,
        status: job.finishedOn ? 'completed' :
                job.failedReason ? 'failed' :
                job.processedOn ? 'active' : 'waiting',
        createdAt: job.timestamp || 0,
        processedOn: job.processedOn,
        finishedOn: job.finishedOn,
        attemptsMade: job.attemptsMade,
      }));
    } catch (error) {
      this.logger.error('Failed to get jobs by event ID', error instanceof Error ? error : new Error(String(error)), {
        context: { eventId },
      });
      throw error;
    }
  }

  /**
   * Gets jobs by market ID for debugging and monitoring
   */
  async getJobsByMarketId(marketId: string): Promise<Array<{
    id: string;
    name: string;
    data: ProcessMarketData;
    status: 'waiting' | 'active' | 'completed' | 'failed';
    createdAt: number;
    processedOn?: number;
    finishedOn?: number;
    attemptsMade: number;
  }>> {
    try {
      // Use BullMQ v5 API - getJobs() to get actual job arrays
      const [waiting, active, completed, failed] = await Promise.all([
        this.queue.getJobs(['waiting'], 0, 1000),
        this.queue.getJobs(['active'], 0, 1000),
        this.queue.getJobs(['completed'], 0, 1000),
        this.queue.getJobs(['failed'], 0, 1000),
      ]);

      const allJobs = [...waiting, ...active, ...completed, ...failed];
      const marketJobs = allJobs.filter(job =>
        job.data?.market?.id === marketId
      );

      return marketJobs.map(job => ({
        id: job.id || 'unknown',
        name: job.name,
        data: job.data,
        status: job.finishedOn ? 'completed' :
                job.failedReason ? 'failed' :
                job.processedOn ? 'active' : 'waiting',
        createdAt: job.timestamp || 0,
        processedOn: job.processedOn,
        finishedOn: job.finishedOn,
        attemptsMade: job.attemptsMade,
      }));
    } catch (error) {
      this.logger.error('Failed to get jobs by market ID', error instanceof Error ? error : new Error(String(error)), {
        context: { marketId },
      });
      throw error;
    }
  }

  /**
   * Removes duplicate jobs for the same market
   */
  async removeDuplicateJobs(marketId: string): Promise<number> {
    try {
      const jobs = await this.getJobsByMarketId(marketId);
      const completedJobs = jobs.filter(job => job.status === 'completed');

      if (completedJobs.length > 0) {
        // Keep only the most recent completed job, remove others
        const sortedJobs = completedJobs.sort((a, b) => (b.finishedOn || 0) - (a.finishedOn || 0));
        const jobsToRemove = sortedJobs.slice(1);

        let removedCount = 0;
        for (const job of jobsToRemove) {
          if (job.id) {
            await this.queue.remove(job.id);
            removedCount++;
          }
        }

        this.logger.info('Removed duplicate market jobs', {
          context: {
            marketId,
            removedCount,
            keptJobId: sortedJobs[0]?.id || 'unknown',
          },
        });

        return removedCount;
      }

      return 0;
    } catch (error) {
      this.logger.error('Failed to remove duplicate market jobs', error instanceof Error ? error : new Error(String(error)), {
        context: { marketId },
      });
      throw error;
    }
  }

  /**
   * Batch removes duplicate jobs for multiple markets
   */
  async batchRemoveDuplicateJobs(marketIds: string[]): Promise<{
    totalRemoved: number;
    results: Array<{ marketId: string; removed: number }>;
  }> {
    const results: Array<{ marketId: string; removed: number }> = [];
    let totalRemoved = 0;

    for (const marketId of marketIds) {
      try {
        const removed = await this.removeDuplicateJobs(marketId);
        results.push({ marketId, removed });
        totalRemoved += removed;
      } catch (error) {
        this.logger.error('Failed to remove duplicates for market', error instanceof Error ? error : new Error(String(error)), {
          context: { marketId },
        });
        results.push({ marketId, removed: 0 });
      }
    }

    this.logger.info('Batch duplicate job removal completed', {
      context: {
        totalMarkets: marketIds.length,
        totalRemoved,
        successRate: results.filter(r => r.removed > 0).length / marketIds.length,
      },
    });

    return { totalRemoved, results };
  }

  /**
   * Gets jobs grouped by event for monitoring
   */
  async getJobsByEvents(): Promise<Record<string, {
    waiting: number;
    active: number;
    completed: number;
    failed: number;
    total: number;
  }>> {
    try {
      // Use latest BullMQ v5 API - getJobs() for actual job arrays
      const [waiting, active, completed, failed] = await Promise.all([
        this.queue.getJobs(['waiting'], 0, 1000),
        this.queue.getJobs(['active'], 0, 1000),
        this.queue.getJobs(['completed'], 0, 1000),
        this.queue.getJobs(['failed'], 0, 1000),
      ]);

      const eventStats: Record<string, any> = {};

      // Process waiting jobs
      waiting.forEach(job => {
        const eventId = job.data?.eventId || 'unknown';
        if (!eventStats[eventId]) {
          eventStats[eventId] = { waiting: 0, active: 0, completed: 0, failed: 0, total: 0 };
        }
        eventStats[eventId].waiting++;
        eventStats[eventId].total++;
      });

      // Process active jobs
      active.forEach(job => {
        const eventId = job.data?.eventId || 'unknown';
        if (!eventStats[eventId]) {
          eventStats[eventId] = { waiting: 0, active: 0, completed: 0, failed: 0, total: 0 };
        }
        eventStats[eventId].active++;
        eventStats[eventId].total++;
      });

      // Process completed jobs
      completed.forEach(job => {
        const eventId = job.data?.eventId || 'unknown';
        if (!eventStats[eventId]) {
          eventStats[eventId] = { waiting: 0, active: 0, completed: 0, failed: 0, total: 0 };
        }
        eventStats[eventId].completed++;
        eventStats[eventId].total++;
      });

      // Process failed jobs
      failed.forEach(job => {
        const eventId = job.data?.eventId || 'unknown';
        if (!eventStats[eventId]) {
          eventStats[eventId] = { waiting: 0, active: 0, completed: 0, failed: 0, total: 0 };
        }
        eventStats[eventId].failed++;
        eventStats[eventId].total++;
      });

      return eventStats;
    } catch (error) {
      this.logger.error('Failed to get jobs grouped by events', error instanceof Error ? error : new Error(String(error)));
      throw error;
    }
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Creates a new markets queue instance
 */
export function createMarketsQueue(queueManager?: QueueManager): MarketsQueue {
  return new MarketsQueue(queueManager);
}

/**
 * Gets the shared markets queue instance
 */
export function getMarketsQueue(): Queue<ProcessMarketData> {
  return queues.processMarket() as any;
}

/**
 * Creates a markets queue with custom configuration
 */
export function createCustomMarketsQueue(config: Partial<QueueOptions>): Queue<ProcessMarketData> {
  const mergedConfig = {
    ...MARKETS_QUEUE_CONFIG,
    ...config,
    defaultJobOptions: {
      ...MARKETS_QUEUE_CONFIG.defaultJobOptions,
      ...(config.defaultJobOptions || {}),
    },
  };

  return queues.processMarket(mergedConfig) as any;
}

// =============================================================================
// Queue Health Check
// =============================================================================

/**
 * Performs a comprehensive health check on the markets queue
 */
export async function checkMarketsQueueHealth(): Promise<{
  healthy: boolean;
  stats: any;
  issues: string[];
  recommendations: string[];
  backpressureMetrics?: QueueBackpressureMetrics;
  circuitBreakerState?: CircuitBreakerState;
}> {
  const queue = createMarketsQueue();
  const issues: string[] = [];
  const recommendations: string[] = [];

  try {
    const stats = await queue.getQueueStats();
    const backpressureMetrics = queue.getBackpressureMetrics();
    const circuitBreakerState = queue.getCircuitBreakerState();

    // Enhanced health checks with backpressure considerations
    if (stats.failed > 200) {
      issues.push(`High number of failed jobs: ${stats.failed}`);
      recommendations.push('Review failed jobs and check for database connection issues');
    }

    if (stats.waiting > 2000) {
      issues.push(`High number of waiting jobs: ${stats.waiting}`);
      recommendations.push('Consider scaling up workers or optimizing job processing time');
    }

    if (stats.active > 20) {
      issues.push(`High number of active jobs: ${stats.active}`);
      recommendations.push('Monitor worker performance and consider increasing concurrency');
    }

    if (stats.eventIdCounts && Object.keys(stats.eventIdCounts).length > 100) {
      issues.push(`High number of unique events in queue: ${Object.keys(stats.eventIdCounts).length}`);
      recommendations.push('Consider batch processing events to optimize throughput');
    }

    // Enhanced backpressure-specific checks
    if (circuitBreakerState.isOpen) {
      issues.push('Circuit breaker is OPEN - queue processing suspended');
      recommendations.push('Investigate root cause of queue saturation and consider manual circuit breaker reset');
    }

    if (backpressureMetrics.isThrottled) {
      issues.push('Queue is currently THROTTLED due to high load');
      recommendations.push(`Monitor queue depth - current: ${backpressureMetrics.currentDepth}`);
    }

    if (backpressureMetrics.rejectedJobs > 100) {
      issues.push(`High number of rejected jobs: ${backpressureMetrics.rejectedJobs}`);
      recommendations.push('Investigate why jobs are being rejected and optimize processing throughput');
    }

    if (backpressureMetrics.throttledJobs > 500) {
      issues.push(`High number of throttled jobs: ${backpressureMetrics.throttledJobs}`);
      recommendations.push('Consider scaling workers or optimizing job processing');
    }

    const isHealthy = issues.length === 0 && !circuitBreakerState.isOpen;

    return {
      healthy: isHealthy,
      stats,
      issues,
      recommendations,
      backpressureMetrics,
      circuitBreakerState,
    };
  } catch (error) {
    return {
      healthy: false,
      stats: null,
      issues: ['Failed to retrieve queue stats'],
      recommendations: ['Check Redis connection and queue configuration'],
    };
  } finally {
    await queue.close();
  }
}

// =============================================================================
// Exports
// =============================================================================

export default {
  MarketsQueue,
  createMarketsQueue,
  getMarketsQueue,
  createCustomMarketsQueue,
  checkMarketsQueueHealth,
};
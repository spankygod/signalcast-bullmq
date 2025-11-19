/**
 * BullMQ queue configuration for events processing
 * Provides production-ready queue setup for event ingestion with proper error handling and monitoring
 */

import { Queue, QueueOptions, Job } from 'bullmq';
import { queueConfigs, queues, QueueManager } from '../config/bullmq';
import { ProcessEventData, JobType } from '../types';
import { logger, createComponentLogger } from '../utils/logger';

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
// Events Queue Configuration
// =============================================================================

/**
 * Queue configuration specifically for events processing
 */
const EVENTS_QUEUE_CONFIG: Partial<QueueOptions> = {
  ...queueConfigs['process-event'],
  settings: {
    maxStalledCount: 1,
  } as any,
  defaultJobOptions: {
    ...queueConfigs['process-event'].defaultJobOptions,
    removeOnComplete: 500,
    removeOnFail: 200,
    attempts: 5,
    backoff: {
      type: 'exponential',
      delay: 2000,
    },
  },
};

// =============================================================================
// Events Queue Class
// =============================================================================

export class EventsQueue {
  private queue: Queue<ProcessEventData>;
  private queueManager: QueueManager;
  private logger = createComponentLogger('events-queue');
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
      throw new Error('QueueManager is required - cannot create EventsQueue without QueueManager');
    }
    this.queueManager = queueManager;

    // Initialize backpressure configuration first
    this.backpressureConfig = {
      enabled: backpressureConfig?.enabled ?? true,
      maxQueueDepth: backpressureConfig?.maxQueueDepth || 3000,
      throttleThreshold: backpressureConfig?.throttleThreshold || 1500,
      circuitBreakerThreshold: backpressureConfig?.circuitBreakerThreshold || 5000,
      circuitBreakerTimeout: backpressureConfig?.circuitBreakerTimeout || 300000, // 5 minutes
      checkInterval: backpressureConfig?.checkInterval || 30000, // 30 seconds
      recoveryThreshold: backpressureConfig?.recoveryThreshold || 300,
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
        await this.initializeQueue();
        this.logger.info('Events queue initialized successfully');
      } catch (error) {
        this.logger.error('Failed to initialize events queue', error instanceof Error ? error : new Error(String(error)));
        throw error;
      }
    }
  }

  private async initializeQueue(): Promise<void> {
    this.queue = await this.createQueue();
    // Event listeners are handled by QueueManager in BullMQ v5
  }

  /**
   * Creates the events queue with optimized configuration
   */
  private async createQueue(): Promise<Queue<ProcessEventData>> {
    this.logger.info('Creating events queue', {
      context: {
        queueName: 'process-event',
        config: EVENTS_QUEUE_CONFIG.defaultJobOptions,
      },
    });

    return this.queueManager.createQueue<ProcessEventData>('process-event', EVENTS_QUEUE_CONFIG);
  }

  /**
   * Sets up comprehensive event listeners for monitoring
   */
  private setupEventListeners(): void {
    // Job lifecycle events
    this.queue.on('waiting', (job: Job<ProcessEventData>) => {
      // Only log waiting events for bootstrap jobs to reduce noise during normal operations
      const jobId = (job as any).id || '';
      if (jobId.startsWith('bootstrap-event-')) {
        this.logger.debug('Bootstrap event job waiting', {
          context: {
            jobId,
            queue: 'process-event',
            status: 'waiting',
          },
        });
      }
    });

    this.queue.on('active' as any, (job: any) => {
      this.logger.info('Event job started', {
        context: {
          jobId: (job as any).id,
          queue: 'process-event',
          status: 'active',
          data: {
            eventId: (job as any).data?.event?.id,
            eventTitle: (job as any).data?.event?.title,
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

      this.logger.info('Event job completed successfully', {
        context: {
          jobId: (job as any).id,
          queue: 'process-event',
          status: 'completed',
          data: {
            eventId: (job as any).data?.event?.id,
            eventTitle: (job as any).data?.event?.title,
            completedAt: job.finishedOn,
            processingTime: job.processedOn && job.finishedOn ? job.finishedOn - job.processedOn : undefined,
          },
        },
      });
    });

    this.queue.on('failed' as any, (job: any, error: any) => {
      const jobId = job?.id || 'unknown';
      const eventId = job?.data?.event?.id || 'unknown';
      const eventTitle = job?.data?.event?.title || 'unknown';

      this.logger.error('Event job failed', error instanceof Error ? error : new Error(String(error)), {
        context: {
          jobId,
          queue: 'process-event',
          status: 'failed',
          data: {
            eventId,
            eventTitle,
            attemptsMade: job?.attemptsMade,
            failedReason: error.message,
          },
        },
      });
    });

    this.queue.on('stalled' as any, (job: any) => {
      this.logger.warn('Event job stalled', {
        context: {
          jobId: (job as any).id,
          queue: 'process-event',
          status: 'stalled',
          data: {
            eventId: (job as any).data?.event?.id,
            eventTitle: (job as any).data?.event?.title,
            attemptsMade: job.attemptsMade,
          },
        },
      });
    });

    this.queue.on('progress', (job, progress) => {
      this.logger.debug('Event job progress', {
        context: {
          jobId: (job as any).id,
          queue: 'process-event',
          progress,
          data: {
            eventId: (job as any).data?.event?.id,
            eventTitle: (job as any).data?.event?.title,
          },
        },
      });
    });

    this.queue.on('error', (error) => {
      this.logger.error('Events queue error', error instanceof Error ? error : new Error(String(error)), {
        context: {
          queue: 'process-event',
          errorType: 'queue-error',
        },
      });
    });

    this.logger.info('Events queue event listeners configured', {
      context: {
        queueName: 'process-event',
      },
    });
  }

  /**
   * Gets the underlying BullMQ queue instance
   */
  getQueue(): Queue<ProcessEventData> {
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
    jobIdCounts?: Record<string, number>;
  }> {
    try {
      // Try to get stats from QueueManager first
      const stats = await this.queueManager.getQueueStats('process-event');

      // Get additional job-specific counts
      // Use BullMQ v5 API - getJobs() with filters for waiting jobs
      let waitingJobs: any[] = [];
      try {
        waitingJobs = await this.queue.getJobs(['waiting'], 0, 1000); // Get first 1000 waiting jobs
      } catch (error) {
        // Fallback - skip detailed job type counting if getJobs fails
        waitingJobs = [];
      }
      const jobIdCounts: Record<string, number> = {};

      waitingJobs.forEach(job => {
        const eventId = job.data?.event?.id || 'unknown';
        jobIdCounts[eventId] = (jobIdCounts[eventId] || 0) + 1;
      });

      return {
        ...stats,
        jobIdCounts: Object.keys(jobIdCounts).length > 0 ? jobIdCounts : undefined,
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
   * Pauses the events queue
   */
  async pause(): Promise<void> {
    this.logger.info('Pausing events queue');
    await this.queueManager.pauseQueue('process-event');
  }

  /**
   * Resumes the events queue
   */
  async resume(): Promise<void> {
    this.logger.info('Resuming events queue');
    await this.queueManager.resumeQueue('process-event');
  }

  /**
   * Drains the events queue (removes all waiting jobs)
   */
  async drain(): Promise<void> {
    this.logger.warn('Draining events queue - all waiting jobs will be removed');
    await this.queueManager.drainQueue('process-event');
  }

  /**
   * Cleans up completed jobs from the events queue
   */
  async cleanCompleted(grace: number = 0, limit: number = 100): Promise<string[]> {
    this.logger.info('Cleaning completed jobs from events queue', {
      context: { grace, limit },
    });
    return await this.queueManager.cleanQueue('process-event', grace, limit, 'completed');
  }

  /**
   * Cleans up failed jobs from the events queue
   */
  async cleanFailed(grace: number = 0, limit: number = 100): Promise<string[]> {
    this.logger.info('Cleaning failed jobs from events queue', {
      context: { grace, limit },
    });
    return await this.queueManager.cleanQueue('process-event', grace, limit, 'failed');
  }

  /**
   * Closes the events queue and cleans up resources
   */
  async close(): Promise<void> {
    this.logger.info('Closing events queue');

    if (this.backpressureTimer) {
      clearInterval(this.backpressureTimer);
      this.backpressureTimer = undefined;
    }

    await this.queueManager.closeQueue('process-event');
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
    // 1. Increase job processing delays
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
        throughputRate: this.backpressureMetrics.throughputRate,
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
   * Job admission control with priority and backpressure considerations
   */
  private shouldAdmitJob(data: ProcessEventData, options?: any): JobAdmissionResult {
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
      const delay = Math.min(2000, this.backpressureMetrics.currentDepth * 15);
      this.backpressureMetrics.throttledJobs++;
      return { admitted: true, delay, priority: 0 };
    }

    this.backpressureMetrics.admittedJobs++;
    return { admitted: true, priority: 0 };
  }

  /**
   * Enhanced add job with backpressure checking and admission control
   */
  async addJobWithBackpressure(
    jobName: string,
    data: ProcessEventData,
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
          eventId: data.event?.id,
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
    data: ProcessEventData,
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
          eventId: data.event?.id,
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
    data: ProcessEventData;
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
        job.data?.event?.id === eventId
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
   * Removes duplicate jobs for the same event
   */
  async removeDuplicateJobs(eventId: string): Promise<number> {
    try {
      const jobs = await this.getJobsByEventId(eventId);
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

        this.logger.info('Removed duplicate event jobs', {
          context: {
            eventId,
            removedCount,
            keptJobId: sortedJobs[0]?.id || 'unknown',
          },
        });

        return removedCount;
      }

      return 0;
    } catch (error) {
      this.logger.error('Failed to remove duplicate jobs', error instanceof Error ? error : new Error(String(error)), {
        context: { eventId },
      });
      throw error;
    }
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Creates a new events queue instance
 */
export function createEventsQueue(queueManager?: QueueManager): EventsQueue {
  return new EventsQueue(queueManager);
}

/**
 * Gets the shared events queue instance
 */
export function getEventsQueue(): Queue<ProcessEventData> {
  return queues.processEvent() as any;
}

/**
 * Creates an events queue with custom configuration
 */
export function createCustomEventsQueue(config: Partial<QueueOptions>): Queue<ProcessEventData> {
  const mergedConfig = {
    ...EVENTS_QUEUE_CONFIG,
    ...config,
    defaultJobOptions: {
      ...EVENTS_QUEUE_CONFIG.defaultJobOptions,
      ...(config.defaultJobOptions || {}),
    },
  };

  return queues.processEvent(mergedConfig) as any;
}

// =============================================================================
// Queue Health Check
// =============================================================================

/**
 * Performs a comprehensive health check on the events queue
 */
export async function checkEventsQueueHealth(): Promise<{
  healthy: boolean;
  stats: any;
  issues: string[];
  recommendations: string[];
  backpressureMetrics?: QueueBackpressureMetrics;
  circuitBreakerState?: CircuitBreakerState;
}> {
  const queue = createEventsQueue();
  const issues: string[] = [];
  const recommendations: string[] = [];

  try {
    const stats = await queue.getQueueStats();
    const backpressureMetrics = queue.getBackpressureMetrics();
    const circuitBreakerState = queue.getCircuitBreakerState();

    // Enhanced health checks with backpressure considerations
    if (stats.failed > 100) {
      issues.push(`High number of failed jobs: ${stats.failed}`);
      recommendations.push('Review failed jobs and consider adjusting retry strategy');
    }

    if (stats.waiting > 1000) {
      issues.push(`High number of waiting jobs: ${stats.waiting}`);
      recommendations.push('Consider adding more workers or optimizing job processing');
    }

    if (stats.active > 10) {
      issues.push(`High number of active jobs: ${stats.active}`);
      recommendations.push('Monitor worker performance and resource utilization');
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

    if (backpressureMetrics.rejectedJobs > 50) {
      issues.push(`High number of rejected jobs: ${backpressureMetrics.rejectedJobs}`);
      recommendations.push('Investigate why jobs are being rejected and optimize processing throughput');
    }

    if (backpressureMetrics.throttledJobs > 200) {
      issues.push(`High number of throttled jobs: ${backpressureMetrics.throttledJobs}`);
      recommendations.push('Consider scaling workers or optimizing job processing');
    }

    if (backpressureMetrics.droppedJobs > 10) {
      issues.push(`Jobs dropped due to extreme load: ${backpressureMetrics.droppedJobs}`);
      recommendations.push('System under extreme load - immediate scaling required');
    }

    // Performance-based health checks
    if (backpressureMetrics.averageProcessingTime && backpressureMetrics.averageProcessingTime > 30000) {
      issues.push(`High average processing time: ${backpressureMetrics.averageProcessingTime}ms`);
      recommendations.push('Optimize job processing logic or check for resource bottlenecks');
    }

    if (backpressureMetrics.throughputRate !== undefined && backpressureMetrics.throughputRate < 1) {
      issues.push(`Low throughput rate: ${backpressureMetrics.throughputRate.toFixed(2)} jobs/sec`);
      recommendations.push('Investigate slow job processing or worker issues');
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
  EventsQueue,
  createEventsQueue,
  getEventsQueue,
  createCustomEventsQueue,
  checkEventsQueueHealth,
};
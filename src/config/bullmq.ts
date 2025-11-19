/**
 * BullMQ configuration and queue management with Redis connection pooling
 * Provides production-ready setup for job queue processing with monitoring and error handling
 * Enhanced with dynamic worker scaling and comprehensive backpressure management
 */

import { Queue, Worker, Job, QueueOptions, WorkerOptions } from 'bullmq';
import { createBullMQRedisClient, redisManager, PooledRedisClient } from './redis';
import { BullMQConfig, JobType, JobResult, FetchEventsJobData, ProcessEventData, ProcessMarketData } from '../types';
import { createBullMQConfig } from './env';
import { backpressureManager, BackpressureLevel } from '../utils/backpressure-manager';
import { logger, createComponentLogger } from '../utils/logger';

// =============================================================================
// Dynamic Worker Scaling Types and Interfaces
// =============================================================================

export interface WorkerScalingConfig {
  enabled: boolean;
  minWorkers: number;
  maxWorkers: number;
  scaleUpThreshold: number; // queue depth percentage
  scaleDownThreshold: number; // queue depth percentage
  checkInterval: number; // milliseconds
  cooldownPeriod: number; // milliseconds
  scalingFactor: number; // multiplier for scaling decisions
  backpressureIntegration: boolean;
}

export interface WorkerPoolMetrics {
  queueName: string;
  currentWorkers: number;
  activeWorkers: number;
  idleWorkers: number;
  processingJobs: number;
  queueDepth: number;
  processingRate: number;
  averageProcessingTime: number;
  memoryUsage: number;
  lastScaleTime: number;
  scalingHistory: Array<{
    timestamp: number;
    from: number;
    to: number;
    reason: string;
    queueDepth: number;
  }>;
}

export interface ScalingDecision {
  shouldScale: boolean;
  direction: 'up' | 'down' | 'none';
  targetWorkers: number;
  reason: string;
  confidence: number;
  metrics: WorkerPoolMetrics;
}

// =============================================================================
// Worker Pool Manager with Dynamic Scaling
// =============================================================================

export class WorkerPoolManager {
  private pools: Map<string, WorkerPool> = new Map();
  private scalingConfig: WorkerScalingConfig;
  private logger = createComponentLogger('worker-pool-manager');
  private scalingTimer?: NodeJS.Timeout;

  constructor(scalingConfig?: Partial<WorkerScalingConfig>) {
    this.scalingConfig = {
      enabled: true,
      minWorkers: 1,
      maxWorkers: 1, // Only 1 worker needed for rate-limited API fetching
      scaleUpThreshold: 0.7,
      scaleDownThreshold: 0.3,
      checkInterval: 30000, // 30 seconds
      cooldownPeriod: 120000, // 2 minutes
      scalingFactor: 1.0, // No scaling since we only have 1 worker
      backpressureIntegration: true,
      ...scalingConfig,
    };

    this.logger.info('Worker Pool Manager initialized', {
      context: { config: this.scalingConfig },
    });

    // Start scaling monitoring if enabled
    if (this.scalingConfig.enabled) {
      this.startScalingMonitoring();
    }
  }

  /**
   * Creates or gets a worker pool for a specific queue
   */
  createWorkerPool<T = any>(
    queueName: JobType,
    processor: (job: Job<T>) => Promise<JobResult>,
    config?: Partial<WorkerOptions>
  ): WorkerPool<T> {
    if (this.pools.has(queueName)) {
      return this.pools.get(queueName)!;
    }

    const pool = new WorkerPool(queueName, processor, this.scalingConfig, config);
    this.pools.set(queueName, pool);

    this.logger.info('Worker pool created', {
      context: { queueName, initialWorkers: pool.getCurrentWorkers() },
    });

    return pool;
  }

  /**
   * Gets a worker pool by queue name
   */
  getWorkerPool<T = any>(queueName: string): WorkerPool<T> | undefined {
    return this.pools.get(queueName) as WorkerPool<T> | undefined;
  }

  /**
   * Starts the scaling monitoring system
   */
  private startScalingMonitoring(): void {
    this.logger.info('Starting dynamic worker scaling monitoring');

    this.scalingTimer = setInterval(
      async () => {
        await this.performScalingCheck();
      },
      this.scalingConfig.checkInterval
    );
  }

  /**
   * Performs scaling check for all worker pools
   */
  private async performScalingCheck(): Promise<void> {
    try {
      for (const [queueName, pool] of this.pools) {
        await this.checkPoolScaling(queueName, pool);
      }
    } catch (error) {
      this.logger.error('Error during scaling check', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Checks and performs scaling for a specific pool
   */
  private async checkPoolScaling(queueName: string, pool: WorkerPool): Promise<void> {
    try {
      const metrics = await pool.getMetrics();
      const decision = await this.makeScalingDecision(metrics);

      if (decision.shouldScale && decision.direction !== 'none') {
        await this.executeScaling(queueName, pool, decision);
      }
    } catch (error) {
      this.logger.error(`Error checking scaling for pool ${queueName}`, error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Makes scaling decision based on metrics and backpressure
   */
  private async makeScalingDecision(metrics: WorkerPoolMetrics): Promise<ScalingDecision> {
    const now = Date.now();
    const timeSinceLastScale = now - metrics.lastScaleTime;

    // Check cooldown period
    if (timeSinceLastScale < this.scalingConfig.cooldownPeriod) {
      return {
        shouldScale: false,
        direction: 'none',
        targetWorkers: metrics.currentWorkers,
        reason: 'Cooldown period active',
        confidence: 1.0,
        metrics,
      };
    }

    // Calculate load score
    const loadScore = this.calculateLoadScore(metrics);

    // Check backpressure level if integration is enabled
    let backpressureMultiplier = 1.0;
    if (this.scalingConfig.backpressureIntegration) {
      const backpressureLevel = backpressureManager.getCurrentLevel();
      backpressureMultiplier = this.getBackpressureMultiplier(backpressureLevel);
    }

    const adjustedLoadScore = loadScore * backpressureMultiplier;

    // Make scaling decision
    if (adjustedLoadScore >= this.scalingConfig.scaleUpThreshold && metrics.currentWorkers < this.scalingConfig.maxWorkers) {
      const targetWorkers = Math.min(
        Math.ceil(metrics.currentWorkers * this.scalingConfig.scalingFactor),
        this.scalingConfig.maxWorkers
      );

      return {
        shouldScale: true,
        direction: 'up',
        targetWorkers,
        reason: `High load detected: ${adjustedLoadScore.toFixed(2)} (backpressure: ${backpressureMultiplier.toFixed(2)})`,
        confidence: Math.min(adjustedLoadScore, 1.0),
        metrics,
      };
    } else if (adjustedLoadScore <= this.scalingConfig.scaleDownThreshold && metrics.currentWorkers > this.scalingConfig.minWorkers) {
      const targetWorkers = Math.max(
        Math.floor(metrics.currentWorkers / this.scalingConfig.scalingFactor),
        this.scalingConfig.minWorkers
      );

      return {
        shouldScale: true,
        direction: 'down',
        targetWorkers,
        reason: `Low load detected: ${adjustedLoadScore.toFixed(2)} (backpressure: ${backpressureMultiplier.toFixed(2)})`,
        confidence: 1.0 - adjustedLoadScore,
        metrics,
      };
    }

    return {
      shouldScale: false,
      direction: 'none',
      targetWorkers: metrics.currentWorkers,
      reason: `Load within acceptable range: ${adjustedLoadScore.toFixed(2)}`,
      confidence: 0.5,
      metrics,
    };
  }

  /**
   * Calculates load score for scaling decisions
   */
  private calculateLoadScore(metrics: WorkerPoolMetrics): number {
    // Queue depth score (0-1)
    const maxQueueDepth = 1000; // Configurable based on expected load
    const queueDepthScore = Math.min(metrics.queueDepth / maxQueueDepth, 1.0);

    // Processing rate score (inverted - lower rate = higher score)
    const processingRateScore = metrics.processingRate > 0 ? Math.max(0, 1 - (metrics.processingRate / 10)) : 1.0;

    // Worker utilization score
    const utilizationScore = metrics.currentWorkers > 0 ? metrics.activeWorkers / metrics.currentWorkers : 0;

    // Memory usage score
    const memoryScore = Math.min(metrics.memoryUsage / 80, 1.0); // 80% as high memory threshold

    // Weighted average
    return (queueDepthScore * 0.4 + processingRateScore * 0.3 + utilizationScore * 0.2 + memoryScore * 0.1);
  }

  /**
   * Gets backpressure multiplier for scaling decisions
   */
  private getBackpressureMultiplier(level: BackpressureLevel): number {
    switch (level) {
      case BackpressureLevel.CRITICAL:
        return 2.0; // Aggressively scale up
      case BackpressureLevel.HIGH:
        return 1.5; // Moderately scale up
      case BackpressureLevel.MEDIUM:
        return 1.2; // Slightly scale up
      case BackpressureLevel.LOW:
        return 1.0; // Normal scaling
      default:
        return 1.0;
    }
  }

  /**
   * Executes scaling decision
   */
  private async executeScaling(queueName: string, pool: WorkerPool, decision: ScalingDecision): Promise<void> {
    try {
      await pool.scaleTo(decision.targetWorkers);

      this.logger.info('Worker pool scaled', {
        context: {
          queueName,
          direction: decision.direction,
          from: pool.getCurrentWorkers(),
          to: decision.targetWorkers,
          reason: decision.reason,
          confidence: decision.confidence,
          queueDepth: decision.metrics.queueDepth,
        },
      });

      // Record scaling event
      await pool.recordScalingEvent(decision);

    } catch (error) {
      this.logger.error(`Failed to scale pool ${queueName}`, error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Gets metrics for all worker pools
   */
  async getAllPoolMetrics(): Promise<Record<string, WorkerPoolMetrics>> {
    const metrics: Record<string, WorkerPoolMetrics> = {};

    for (const [queueName, pool] of this.pools) {
      try {
        metrics[queueName] = await pool.getMetrics();
      } catch (error) {
        this.logger.error(`Failed to get metrics for pool ${queueName}`, error instanceof Error ? error : new Error(String(error)));
      }
    }

    return metrics;
  }

  /**
   * Stops the scaling monitoring system
   */
  async stop(): Promise<void> {
    if (this.scalingTimer) {
      clearInterval(this.scalingTimer);
      this.scalingTimer = undefined;
    }

    // Close all worker pools
    for (const [queueName, pool] of this.pools) {
      await pool.close();
    }

    this.pools.clear();
    this.logger.info('Worker Pool Manager stopped');
  }
}

// =============================================================================
// Worker Pool Implementation
// =============================================================================

class WorkerPool<T = any> {
  private queueName: JobType;
  private processor: (job: Job<T>) => Promise<JobResult>;
  private scalingConfig: WorkerScalingConfig;
  private workerOptions: Partial<WorkerOptions>;
  private workers: Worker<T>[] = [];
  private metrics: WorkerPoolMetrics;
  private logger = createComponentLogger('worker-pool');
  private processingTimes: number[] = [];
  private lastThroughputCalculation = 0;
  private jobsCompletedInLastPeriod = 0;

  constructor(
    queueName: JobType,
    processor: (job: Job<T>) => Promise<JobResult>,
    scalingConfig: WorkerScalingConfig,
    workerOptions?: Partial<WorkerOptions>
  ) {
    this.queueName = queueName;
    this.processor = processor;
    this.scalingConfig = scalingConfig;
    this.workerOptions = workerOptions || {};

    this.metrics = {
      queueName,
      currentWorkers: 0,
      activeWorkers: 0,
      idleWorkers: 0,
      processingJobs: 0,
      queueDepth: 0,
      processingRate: 0,
      averageProcessingTime: 0,
      memoryUsage: 0,
      lastScaleTime: 0,
      scalingHistory: [],
    };

    // Start with minimum workers
    this.scaleTo(this.scalingConfig.minWorkers);
  }

  /**
   * Scales the worker pool to a specific number of workers
   */
  async scaleTo(targetWorkers: number): Promise<void> {
    const currentWorkers = this.workers.length;

    if (targetWorkers > currentWorkers) {
      await this.scaleUp(targetWorkers - currentWorkers);
    } else if (targetWorkers < currentWorkers) {
      await this.scaleDown(currentWorkers - targetWorkers);
    }

    this.metrics.currentWorkers = this.workers.length;
    this.metrics.lastScaleTime = Date.now();
  }

  /**
   * Scales up by adding workers
   */
  private async scaleUp(additionalWorkers: number): Promise<void> {
    const pooledRedisClient = redisManager.getBullMQConnection();

    for (let i = 0; i < additionalWorkers; i++) {
      try {
        const worker = new Worker(
          this.queueName,
          this.processor,
          {
            connection: pooledRedisClient as any,
            concurrency: 1, // Each worker handles one job at a time
            ...this.workerOptions,
          }
        );

        // Set up worker event listeners
        this.setupWorkerEventListeners(worker);

        this.workers.push(worker);

        this.logger.info(`Worker added to pool ${this.queueName}`, {
          context: {
            totalWorkers: this.workers.length,
            workerId: worker.id,
          },
        });

      } catch (error) {
        this.logger.error('Failed to create worker', error instanceof Error ? error : new Error(String(error)));
      }
    }
  }

  /**
   * Scales down by removing workers
   */
  private async scaleDown(workersToRemove: number): Promise<void> {
    const workersToClose = this.workers.slice(-workersToRemove);

    for (const worker of workersToClose) {
      try {
        await worker.close();
        const index = this.workers.indexOf(worker);
        if (index > -1) {
          this.workers.splice(index, 1);
        }

        this.logger.info(`Worker removed from pool ${this.queueName}`, {
          context: {
            totalWorkers: this.workers.length,
            workerId: worker.id,
          },
        });

      } catch (error) {
        this.logger.error('Failed to close worker', error instanceof Error ? error : new Error(String(error)));
      }
    }
  }

  /**
   * Sets up event listeners for a worker
   */
  private setupWorkerEventListeners(worker: Worker<T>): void {
    worker.on('active', () => {
      this.metrics.activeWorkers++;
      this.metrics.idleWorkers = Math.max(0, this.metrics.idleWorkers - 1);
    });

    worker.on('completed', (job) => {
      this.metrics.activeWorkers--;
      this.metrics.idleWorkers++;

      // Track processing time
      if (job.processedOn && job.finishedOn) {
        const processingTime = job.finishedOn - job.processedOn;
        this.processingTimes.push(processingTime);

        // Keep only last 100 processing times
        if (this.processingTimes.length > 100) {
          this.processingTimes = this.processingTimes.slice(-100);
        }
      }
    });

    worker.on('failed', () => {
      this.metrics.activeWorkers--;
      this.metrics.idleWorkers++;
    });

    worker.on('error', (error) => {
      this.logger.error(`Worker error in pool ${this.queueName}`, error instanceof Error ? error : new Error(String(error)));
    });
  }

  /**
   * Gets current pool metrics
   */
  async getMetrics(): Promise<WorkerPoolMetrics> {
    try {
      // Get queue stats
      const queue = createQueue(this.queueName);
      const queueCounts = await queue.getJobCounts();
      const queueStats = {
        waiting: queueCounts.waiting || 0,
        active: queueCounts.active || 0,
        completed: queueCounts.completed || 0,
        failed: queueCounts.failed || 0,
        delayed: queueCounts.delayed || 0,
        paused: queueCounts.paused || 0
      };
      await queue.close();

      this.metrics.queueDepth = queueStats.waiting + queueStats.active;

      // Calculate throughput
      const now = Date.now();
      if (this.lastThroughputCalculation > 0) {
        const timeDiff = (now - this.lastThroughputCalculation) / 1000; // seconds
        const newCompleted = queueStats.completed - this.jobsCompletedInLastPeriod;
        this.metrics.processingRate = newCompleted / timeDiff;
      }

      this.lastThroughputCalculation = now;
      this.jobsCompletedInLastPeriod = queueStats.completed;

      // Calculate average processing time
      if (this.processingTimes.length > 0) {
        const sum = this.processingTimes.reduce((a, b) => a + b, 0);
        this.metrics.averageProcessingTime = sum / this.processingTimes.length;
      }

      // Get memory usage
      const memUsage = process.memoryUsage();
      this.metrics.memoryUsage = (memUsage.heapUsed / memUsage.heapTotal) * 100;

      // Update worker counts
      this.metrics.currentWorkers = this.workers.length;
      this.metrics.idleWorkers = Math.max(0, this.metrics.currentWorkers - this.metrics.activeWorkers);

      return { ...this.metrics };

    } catch (error) {
      this.logger.error(`Failed to get metrics for pool ${this.queueName}`, error instanceof Error ? error : new Error(String(error)));
      return this.metrics;
    }
  }

  /**
   * Records a scaling event
   */
  async recordScalingEvent(decision: ScalingDecision): Promise<void> {
    this.metrics.scalingHistory.push({
      timestamp: Date.now(),
      from: this.metrics.currentWorkers,
      to: decision.targetWorkers,
      reason: decision.reason,
      queueDepth: decision.metrics.queueDepth,
    });

    // Keep only last 50 scaling events
    if (this.metrics.scalingHistory.length > 50) {
      this.metrics.scalingHistory = this.metrics.scalingHistory.slice(-50);
    }
  }

  /**
   * Gets current worker count
   */
  getCurrentWorkers(): number {
    return this.workers.length;
  }

  /**
   * Closes all workers in the pool
   */
  async close(): Promise<void> {
    for (const worker of this.workers) {
      try {
        await worker.close();
      } catch (error) {
        this.logger.error('Failed to close worker during pool shutdown', error instanceof Error ? error : new Error(String(error)));
      }
    }

    this.workers = [];
    this.logger.info(`Worker pool ${this.queueName} closed`);
  }
}

// =============================================================================
// Global Worker Pool Manager Instance
// =============================================================================

export const workerPoolManager = new WorkerPoolManager();

/**
 * Default BullMQ configuration from environment
 */
export function getDefaultBullMQConfig(): BullMQConfig {
  return createBullMQConfig();
}

/**
 * Queue configuration options
 */
export const queueConfigs = {
  'fetch-events': {
    defaultJobOptions: {
      removeOnComplete: 100,
      removeOnFail: 50,
      attempts: 3,
      backoff: {
        type: 'exponential',
        delay: 2000,
      },
    },
  },
  'process-event': {
    defaultJobOptions: {
      removeOnComplete: 200,
      removeOnFail: 100,
      attempts: 5,
      backoff: {
        type: 'exponential',
        delay: 1000,
      },
    },
  },
  'process-market': {
    defaultJobOptions: {
      removeOnComplete: 500,
      removeOnFail: 200,
      attempts: 5,
      backoff: {
        type: 'exponential',
        delay: 1000,
      },
    },
  },
} as const;

/**
 * Creates a BullMQ queue with optimized settings using pooled Redis connections
 */
export function createQueue<T = any>(
  name: JobType,
  config?: Partial<QueueOptions>
): Queue<T> {
  const pooledRedisClient = redisManager.getBullMQConnection();
  const defaultConfig = queueConfigs[name] || queueConfigs['process-event'];

  return new Queue(name, {
    connection: pooledRedisClient as any, // BullMQ expects a Redis-like interface
    defaultJobOptions: {
      ...defaultConfig.defaultJobOptions,
      ...(config?.defaultJobOptions || {}),
    },
    settings: {
      ...config?.settings,
    },
    ...config,
  });
}

/**
 * Creates a BullMQ worker with optimized settings using pooled Redis connections
 */
export function createWorker<T = any>(
  queueName: JobType,
  processor: (job: Job<T>) => Promise<JobResult>,
  config?: Partial<WorkerOptions>
): Worker<T> {
  const pooledRedisClient = redisManager.getBullMQConnection();
  const defaultConfig = getDefaultBullMQConfig();

  return new Worker(
    queueName,
    processor,
    {
      connection: pooledRedisClient as any, // BullMQ expects a Redis-like interface
      concurrency: defaultConfig.concurrency[getConcurrencyKey(queueName)],
      removeOnComplete: { count: 100 },
      removeOnFail: { count: 50 },
      stalledInterval: 30000,
      maxStalledCount: 1,
      ...config,
    }
  );
}

/**
 * QueueScheduler is not needed in BullMQ v5
 * Delayed jobs and retries are handled automatically
 */
export function createQueueScheduler(
  queueName: JobType,
  config?: Record<string, any>
): null {
  // Return null as QueueScheduler is deprecated in BullMQ v5
  return null;
}

/**
 * Maps queue names to concurrency settings
 */
function getConcurrencyKey(queueName: JobType): keyof BullMQConfig['concurrency'] {
  switch (queueName) {
    case 'fetch-events':
      return 'eventProcessor';
    case 'process-event':
      return 'eventProcessor';
    case 'process-market':
      return 'marketProcessor';
    default:
      return 'eventProcessor';
  }
}

/**
 * Enhanced Queue management class with backpressure integration and dynamic scaling
 */
export class QueueManager {
  private queues: Map<string, Queue<any, any, string, any, any, string>> = new Map();
  private workers: Map<string, Worker<any, any, string>> = new Map();
  private queueEvents: Map<string, import('bullmq').QueueEvents> = new Map();
  private redisConnection?: import('ioredis').Redis;
  private isShuttingDown = false;
  private logger = createComponentLogger('queue-manager');
  private backpressureIntegrationEnabled = true;

  constructor(redisConnection?: import('ioredis').Redis) {
    this.redisConnection = redisConnection;
  }

  /**
   * Creates and registers a queue
   */
  async createQueue<T = any>(name: string, config?: Partial<QueueOptions>): Promise<Queue<T, any, string, T, any, string>> {
    if (this.queues.has(name)) {
      this.logger.debug(`Queue '${name}' already registered, returning existing instance`);
      return this.queues.get(name)! as any;
    }

    this.logger.info(`Creating and registering queue: ${name}`, {
      context: {
        queueName: name,
        configKeys: config ? Object.keys(config) : [],
        existingQueues: Array.from(this.queues.keys())
      }
    });

    const queue = createQueue<T>(name as JobType, config);

    // Set up queue event listeners using the new event system
    const { QueueEvents } = await import('bullmq');
    const queueEvents = new QueueEvents(name, {
      connection: config?.connection || this.redisConnection!
    });

    queueEvents.on('error', (error: Error) => {
      console.error(`Queue '${name}' events error:`, error);
    });

    // Removed console.debug logs to prevent duplicate logging with queue-specific event listeners
    // Individual queues handle their own event logging in their respective files

    queueEvents.on('failed', ({ jobId, failedReason }) => {
      console.error(`Job ${jobId} in queue '${name}' failed:`, failedReason);
    });

    // Store queue events for cleanup
    this.queueEvents.set(name, queueEvents);

    this.queues.set(name, queue);

    this.logger.info(`Queue '${name}' successfully registered`, {
      context: {
        queueName: name,
        totalQueues: this.queues.size,
        allQueues: Array.from(this.queues.keys())
      }
    });

    return queue as any;
  }

  /**
   * Creates and registers a worker (legacy method - use createWorkerPool for dynamic scaling)
   */
  createWorker<T = any>(
    queueName: string,
    processor: (job: Job<T>) => Promise<JobResult>,
    config?: Partial<WorkerOptions>
  ): Worker {
    if (this.workers.has(queueName)) {
      return this.workers.get(queueName)!;
    }

    const worker = createWorker(queueName as JobType, processor, config);

    // Set up worker event listeners
    worker.on('error', (error: Error) => {
      this.logger.error(`Worker for queue '${queueName}' error`, error);
    });

    worker.on('closing', () => {
      this.logger.info(`Worker for queue '${queueName}' is closing`);
    });

    worker.on('closed', () => {
      this.logger.info(`Worker for queue '${queueName}' has closed`);
    });

    worker.on('ready', () => {
      this.logger.info(`Worker for queue '${queueName}' is ready`);
    });

    worker.on('stalled', (job: any) => {
      this.logger.warn(`Job ${job?.id} in queue '${queueName}' has stalled`);
    });

    this.workers.set(queueName, worker);
    return worker;
  }

  /**
   * Creates a worker pool with dynamic scaling capabilities
   */
  createWorkerPool<T = any>(
    queueName: JobType,
    processor: (job: Job<T>) => Promise<JobResult>,
    scalingConfig?: Partial<WorkerScalingConfig>,
    workerConfig?: Partial<WorkerOptions>
  ): WorkerPool<T> {
    this.logger.info('Creating worker pool with dynamic scaling', {
      context: { queueName, scalingEnabled: scalingConfig?.enabled ?? true },
    });

    const pool = workerPoolManager.createWorkerPool(queueName, processor, workerConfig);

    // Register queue with backpressure manager if integration is enabled
    if (this.backpressureIntegrationEnabled) {
      this.registerQueueWithBackpressure(queueName);
    }

    return pool;
  }

  /**
   * Gets a worker pool for a specific queue
   */
  getWorkerPool<T = any>(queueName: string): WorkerPool<T> | undefined {
    return workerPoolManager.getWorkerPool(queueName);
  }

  /**
   * Registers a queue with the backpressure manager
   */
  private registerQueueWithBackpressure(queueName: string): void {
    try {
      const queue = this.queues.get(queueName);
      if (queue) {
        backpressureManager.registerQueue({
          getName: () => queueName,
          getBackpressureMetrics: () => ({}), // Would be implemented by queue classes
          getCircuitBreakerState: () => ({}), // Would be implemented by queue classes
          pause: async () => await queue.pause(),
          resume: async () => await queue.resume(),
          getQueueStats: async () => {
            // Use BullMQ v5 API - getJobCounts() returns counts directly
            const counts = await queue.getJobCounts();
            const waiting = counts.waiting || 0;
            const active = counts.active || 0;
            const completed = counts.completed || 0;
            const failed = counts.failed || 0;
            const delayed = counts.delayed || 0;
            return {
              waiting,
              active,
              completed,
              failed,
              delayed,
              isPaused: await queue.isPaused(),
            };
          },
        });

        this.logger.info(`Queue ${queueName} registered with backpressure manager`);
      }
    } catch (error) {
      this.logger.error(`Failed to register queue ${queueName} with backpressure manager`, error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * QueueScheduler is deprecated in BullMQ v5
   */
  createScheduler(queueName: string, config?: Record<string, any>): null {
    console.log(`QueueScheduler not needed for queue '${queueName}' in BullMQ v5`);
    return null;
  }

  /**
   * Gets a queue by name
   */
  getQueue<T = any>(name: string): Queue<T> | undefined {
    return this.queues.get(name) as Queue<T> | undefined;
  }

  /**
   * Gets a worker by queue name
   */
  getWorker<T = any>(queueName: string): Worker<T> | undefined {
    return this.workers.get(queueName) as Worker<T> | undefined;
  }

  /**
   * Gets a scheduler by queue name (deprecated in BullMQ v5)
   */
  getScheduler(queueName: string): null {
    return null;
  }

  /**
   * Closes a specific queue
   */
  async closeQueue(name: string): Promise<void> {
    const queue = this.queues.get(name);
    if (queue) {
      await queue.close();
      this.queues.delete(name);
    }
  }

  /**
   * Closes a specific worker
   */
  async closeWorker(queueName: string): Promise<void> {
    const worker = this.workers.get(queueName);
    if (worker) {
      await worker.close();
      this.workers.delete(queueName);
    }
  }

  /**
   * Closes a specific scheduler (deprecated in BullMQ v5)
   */
  async closeScheduler(queueName: string): Promise<void> {
    // No-op in BullMQ v5
    console.log(`Scheduler close not needed for queue '${queueName}' in BullMQ v5`);
  }

  /**
   * Closes all queues and workers with enhanced error handling and sequential shutdown
   * Includes worker pool manager shutdown for dynamic scaling
   */
  async closeAll(): Promise<void> {
    if (this.isShuttingDown) {
      this.logger.warn('QueueManager is already shutting down');
      return;
    }

    this.isShuttingDown = true;
    this.logger.info('Starting graceful shutdown of all BullMQ components...');

    const shutdownResults: Array<{ name: string; type: 'worker' | 'queue' | 'worker-pool'; success: boolean; error?: string; duration: number }> = [];

    // Step 0: Shutdown worker pool manager first (this handles dynamic workers)
    try {
      const startTime = Date.now();
      await workerPoolManager.stop();
      const duration = Date.now() - startTime;
      shutdownResults.push({ name: 'worker-pool-manager', type: 'worker-pool', success: true, duration });
      this.logger.info(`Worker pool manager shutdown completed in ${duration}ms`);
    } catch (error) {
      const duration = Date.now() - Date.now();
      const errorMessage = error instanceof Error ? error.message : String(error);
      shutdownResults.push({ name: 'worker-pool-manager', type: 'worker-pool', success: false, error: errorMessage, duration });
      this.logger.error(`Failed to shutdown worker pool manager: ${errorMessage}`);
    }

    // Step 1: Close all legacy workers first with timeout (stop processing new jobs)
    const workerEntries = Array.from(this.workers.entries());
    this.logger.info(`Closing ${workerEntries.length} legacy workers...`);

    for (const [name, worker] of workerEntries) {
      const startTime = Date.now();
      try {
        this.logger.info(`Closing legacy worker for queue '${name}'...`);

        // Create timeout promise for worker shutdown
        const workerClosePromise = worker.close();
        const timeoutPromise = new Promise<void>((_, reject) => {
          setTimeout(() => {
            reject(new Error(`Worker close timeout for queue '${name}' (10000ms)`));
          }, 10000); // 10 second timeout
        });

        // Race between close and timeout
        await Promise.race([workerClosePromise, timeoutPromise]);

        const duration = Date.now() - startTime;
        shutdownResults.push({ name, type: 'worker', success: true, duration });
        this.logger.info(`Legacy worker for queue '${name}' closed successfully in ${duration}ms`);

      } catch (error) {
        const duration = Date.now() - startTime;
        const errorMessage = error instanceof Error ? error.message : String(error);
        shutdownResults.push({ name, type: 'worker', success: false, error: errorMessage, duration });
        this.logger.error(`Failed to close legacy worker for queue '${name}' after ${duration}ms: ${errorMessage}`);
      }
    }

    // Step 2: Wait a brief moment for workers to finish completely
    await new Promise(resolve => setTimeout(resolve, 1000));

    // Step 3: Close all queues with timeout
    const queueEntries = Array.from(this.queues.entries());
    this.logger.info(`Closing ${queueEntries.length} queues...`);

    for (const [name, queue] of queueEntries) {
      const startTime = Date.now();
      try {
        this.logger.info(`Closing queue '${name}'...`);

        // Create timeout promise for queue shutdown
        const queueClosePromise = queue.close();
        const timeoutPromise = new Promise<void>((_, reject) => {
          setTimeout(() => {
            reject(new Error(`Queue close timeout for '${name}' (15000ms)`));
          }, 15000); // 15 second timeout
        });

        // Race between close and timeout
        await Promise.race([queueClosePromise, timeoutPromise]);

        const duration = Date.now() - startTime;
        shutdownResults.push({ name, type: 'queue', success: true, duration });
        this.logger.info(`Queue '${name}' closed successfully in ${duration}ms`);

      } catch (error) {
        const duration = Date.now() - startTime;
        const errorMessage = error instanceof Error ? error.message : String(error);
        shutdownResults.push({ name, type: 'queue', success: false, error: errorMessage, duration });
        this.logger.error(`Failed to close queue '${name}' after ${duration}ms: ${errorMessage}`);
      }
    }

    // Step 4: Stop backpressure manager
    try {
      await backpressureManager.stop();
      this.logger.info('Backpressure manager stopped');
    } catch (error) {
      this.logger.error('Failed to stop backpressure manager', error instanceof Error ? error : new Error(String(error)));
    }

    // Step 5: Clear internal state
    this.workers.clear();
    this.queues.clear();

    // Step 6: Log shutdown summary
    const successfulCloses = shutdownResults.filter(r => r.success).length;
    const totalComponents = shutdownResults.length;
    const totalDuration = Math.max(...shutdownResults.map(r => r.duration));

    this.logger.info(`BullMQ shutdown completed: ${successfulCloses}/${totalComponents} components closed in ${totalDuration}ms`);

    if (successfulCloses < totalComponents) {
      const failedCloses = shutdownResults.filter(r => !r.success);
      this.logger.error('Failed to close some BullMQ components', { failedCloses });
    }

    this.isShuttingDown = false;
    this.logger.info('QueueManager shutdown process completed');
  }

  /**
   * Gets queue statistics
   */
  async getQueueStats(name: string): Promise<{
    waiting: number;
    active: number;
    completed: number;
    failed: number;
    delayed: number;
    isPaused: boolean;
  }> {
    const queue = this.queues.get(name);
    if (!queue) {
      throw new Error(`Queue '${name}' not found`);
    }

    // Use BullMQ v5 API - getJobCounts() returns all counts in one call
    const counts = await queue.getJobCounts();
    const isPaused = await queue.isPaused();

    return {
      waiting: counts.waiting || 0,
      active: counts.active || 0,
      completed: counts.completed || 0,
      failed: counts.failed || 0,
      delayed: counts.delayed || 0,
      isPaused,
    };
  }

  /**
   * Gets all queue statistics
   */
  async getAllQueueStats(): Promise<Record<string, any>> {
    const stats: Record<string, any> = {};

    this.logger.debug(`Getting stats for ${this.queues.size} registered queues`, {
      context: {
        registeredQueues: Array.from(this.queues.keys())
      }
    });

    for (const [name] of this.queues) {
      try {
        stats[name] = await this.getQueueStats(name);
        this.logger.debug(`Successfully retrieved stats for queue '${name}'`, {
          context: {
            queueName: name,
            stats: stats[name]
          }
        });
      } catch (error) {
        const errorMessage = error instanceof Error ? error.message : 'Unknown error';
        stats[name] = { error: errorMessage };
        this.logger.error(`Failed to get stats for queue '${name}'`, error instanceof Error ? error : new Error(String(error)));
      }
    }

    this.logger.debug(`Queue stats summary: ${Object.keys(stats).length} queues processed`, {
      context: {
        successfulQueues: Object.keys(stats).filter(name => !stats[name].error),
        failedQueues: Object.keys(stats).filter(name => stats[name].error),
        statsSummary: Object.keys(stats).reduce((acc, name) => {
          acc[name] = stats[name].error ? 'error' : 'success';
          return acc;
        }, {} as Record<string, string>)
      }
    });

    return stats;
  }

  /**
   * Pauses a queue
   */
  async pauseQueue(name: string): Promise<void> {
    const queue = this.queues.get(name);
    if (queue) {
      await queue.pause();
    }
  }

  /**
   * Resumes a queue
   */
  async resumeQueue(name: string): Promise<void> {
    const queue = this.queues.get(name);
    if (queue) {
      await queue.resume();
    }
  }

  /**
   * Drains a queue (removes all waiting jobs)
   */
  async drainQueue(name: string): Promise<void> {
    const queue = this.queues.get(name);
    if (queue) {
      await queue.drain();
    }
  }

  /**
   * Cleans a queue (removes jobs based on criteria) with enhanced error handling
   */
  async cleanQueue(
    name: string,
    grace: number = 0,
    limit: number = 100,
    type: 'completed' | 'failed' = 'completed'
  ): Promise<string[]> {
    const queue = this.queues.get(name);
    if (!queue) {
      console.warn(`Queue '${name}' not found for cleaning`);
      return [];
    }

    try {
      console.log(`Cleaning ${type} jobs from queue '${name}' (grace: ${grace}ms, limit: ${limit})`);
      const cleanedJobs = await queue.clean(grace, limit, type);
      console.log(`Cleaned ${cleanedJobs.length} ${type} jobs from queue '${name}'`);
      return cleanedJobs;
    } catch (error) {
      console.error(`Error cleaning ${type} jobs from queue '${name}':`, error);
      return [];
    }
  }

  /**
   * Gets comprehensive health status for all queues and workers
   */
  async getHealthStatus(): Promise<{
    healthy: boolean;
    totalQueues: number;
    totalWorkers: number;
    queueStatus: Record<string, { status: 'active' | 'paused' | 'error'; error?: string }>;
    workerStatus: Record<string, { status: 'running' | 'stopped' | 'error'; error?: string }>;
    issues: string[];
    recommendations: string[];
  }> {
    const issues: string[] = [];
    const recommendations: string[] = [];
    const queueStatus: Record<string, any> = {};
    const workerStatus: Record<string, any> = {};

    // Check queue health
    for (const [name, queue] of this.queues) {
      try {
        const counts = await queue.getJobCounts();
        const stats = {
          waiting: counts.waiting || 0,
          active: counts.active || 0,
          completed: counts.completed || 0,
          failed: counts.failed || 0,
          delayed: counts.delayed || 0,
          paused: counts.paused || 0
        };
        const isPaused = await queue.isPaused();

        queueStatus[name] = {
          status: isPaused ? 'paused' : 'active',
          stats,
        };

        // Health checks
        if (stats.waiting > 10000) {
          issues.push(`Queue '${name}' has too many waiting jobs: ${stats.waiting}`);
          recommendations.push(`Scale workers for queue '${name}' or investigate processing bottlenecks`);
        }

        if (stats.failed > stats.completed * 0.1) { // More than 10% failure rate
          issues.push(`Queue '${name}' has high failure rate: ${stats.failed}/${stats.completed}`);
          recommendations.push(`Review failed jobs in queue '${name}' for common error patterns`);
        }

      } catch (error) {
        queueStatus[name] = {
          status: 'error',
          error: error instanceof Error ? error.message : String(error),
        };
        issues.push(`Queue '${name}' health check failed`);
      }
    }

    // Check worker health
    for (const [name, worker] of this.workers) {
      try {
        // BullMQ v5 doesn't have direct worker status, so we check if it's still registered
        workerStatus[name] = {
          status: 'running', // If we can access it, assume it's running
        };

      } catch (error) {
        workerStatus[name] = {
          status: 'error',
          error: error instanceof Error ? error.message : String(error),
        };
        issues.push(`Worker for queue '${name}' health check failed`);
      }
    }

    const healthy = issues.length === 0;

    return {
      healthy,
      totalQueues: this.queues.size,
      totalWorkers: this.workers.size,
      queueStatus,
      workerStatus,
      issues,
      recommendations,
    };
  }

  /**
   * Force drains specific queues to clear backlog (emergency use)
   */
  async emergencyDrainQueues(queueNames?: string[]): Promise<{
    success: string[];
    failed: Array<{ name: string; error: string }>;
  }> {
    const targetQueues = queueNames || Array.from(this.queues.keys());
    const success: string[] = [];
    const failed: Array<{ name: string; error: string }> = [];

    console.warn(`Emergency drain initiated for queues: ${targetQueues.join(', ')}`);

    for (const name of targetQueues) {
      try {
        const queue = this.queues.get(name);
        if (!queue) {
          failed.push({ name, error: 'Queue not found' });
          continue;
        }

        await queue.drain();
        success.push(name);
        console.log(`Emergency drain completed for queue '${name}'`);

      } catch (error) {
        const errorMessage = error instanceof Error ? error.message : String(error);
        failed.push({ name, error: errorMessage });
        console.error(`Emergency drain failed for queue '${name}':`, errorMessage);
      }
    }

    return { success, failed };
  }

  /**
   * Gets detailed queue metrics for monitoring
   */
  async getDetailedMetrics(): Promise<{
    timestamp: number;
    queues: Record<string, {
      waiting: number;
      active: number;
      completed: number;
      failed: number;
      delayed: number;
      paused: boolean;
      processingRate?: number;
    }>;
    workers: Record<string, {
      status: string;
      registered: boolean;
    }>;
    system: {
      totalQueues: number;
      totalWorkers: number;
      isShuttingDown: boolean;
    };
  }> {
    const queueMetrics: Record<string, any> = {};
    const workerMetrics: Record<string, any> = {};

    // Collect detailed queue metrics
    for (const [name, queue] of this.queues) {
      try {
        // Use BullMQ v5 API - getJobCounts() returns all counts in one call
        const counts = await queue.getJobCounts();
        const isPaused = await queue.isPaused();

        queueMetrics[name] = {
          waiting: counts.waiting || 0,
          active: counts.active || 0,
          completed: counts.completed || 0,
          failed: counts.failed || 0,
          delayed: counts.delayed || 0,
          paused: isPaused,
        };

        // Calculate processing rate (simplified - would need historical data for accuracy)
        if (counts.completed > 0 || counts.failed > 0) {
          queueMetrics[name].processingRate = counts.completed / (counts.completed + counts.failed);
        }

      } catch (error) {
        queueMetrics[name] = {
          waiting: 0,
          active: 0,
          completed: 0,
          failed: 0,
          delayed: 0,
          paused: false,
          error: error instanceof Error ? error.message : String(error),
        };
      }
    }

    // Collect worker metrics
    for (const [name, worker] of this.workers) {
      workerMetrics[name] = {
        status: 'registered', // Basic status - BullMQ v5 limited introspection
        registered: true,
      };
    }

    return {
      timestamp: Date.now(),
      queues: queueMetrics,
      workers: workerMetrics,
      system: {
        totalQueues: this.queues.size,
        totalWorkers: this.workers.size,
        isShuttingDown: this.isShuttingDown,
      },
    };
  }
}

// Global queue manager instance
export const queueManager = new QueueManager();

/**
 * Pre-configured queue creators for different job types
 */
export const queues = {
  /**
   * Creates the fetch-events queue
   */
  fetchEvents: (config?: Partial<QueueOptions>) =>
    queueManager.createQueue<FetchEventsJobData>('fetch-events', config),

  /**
   * Creates the process-event queue
   */
  processEvent: (config?: Partial<QueueOptions>) =>
    queueManager.createQueue<ProcessEventData>('process-event', config),

  /**
   * Creates the process-market queue
   */
  processMarket: (config?: Partial<QueueOptions>) =>
    queueManager.createQueue<ProcessMarketData>('process-market', config),

  };

/**
 * Expose redisManager.getBullMQConnection for compatibility
 */
export function getBullMQConnection(): PooledRedisClient {
  return redisManager.getBullMQConnection();
}

/**
 * Graceful shutdown handler for BullMQ
 */
export function setupBullMQGracefulShutdown(): void {
  const gracefulShutdown = async (signal: string): Promise<void> => {
    console.log(`Received ${signal}, shutting down BullMQ...`);
    try {
      await queueManager.closeAll();
      console.log('BullMQ components closed successfully');
    } catch (error) {
      console.error('Error during BullMQ shutdown:', error);
    }
  };

  process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
  process.on('SIGINT', () => gracefulShutdown('SIGINT'));
  process.on('SIGUSR2', () => gracefulShutdown('SIGUSR2')); // For nodemon
}

/**
 * Utility functions for job management
 */
export const jobUtils = {
  /**
   * Creates a delayed job
   */
  async createDelayedJob<T>(
    queue: Queue<T>,
    name: string,
    data: T,
    delayMs: number,
    options?: any
  ): Promise<Job<T>> {
    return await queue.add(name as any, data as any, {
      delay: delayMs,
      ...options,
    }) as Job<T>;
  },

  /**
   * Creates a recurring job
   */
  async createRecurringJob<T>(
    queue: Queue<T>,
    name: string,
    data: T,
    cronExpression: string,
    options?: any
  ): Promise<void> {
    await queue.add(name as any, data as any, {
      repeat: { pattern: cronExpression },
      ...options,
    });
  },

  /**
   * Gets job details
   */
  async getJobDetails<T>(job: Job<T>): Promise<{
    id: string;
    name: string;
    data: T;
    progress: any;
    processedOn?: number;
    finishedOn?: number;
    failedReason?: string;
    returnvalue?: JobResult;
  }> {
    return {
      id: job.id!,
      name: job.name,
      data: job.data,
      progress: job.progress,
      processedOn: job.processedOn,
      finishedOn: job.finishedOn,
      failedReason: job.failedReason,
      returnvalue: job.returnvalue,
    };
  },

  /**
   * Retry a failed job
   */
  async retryJob(job: Job): Promise<void> {
    await job.retry();
  },

  /**
   * Promote a delayed job
   */
  async promoteJob(job: Job): Promise<void> {
    await job.promote();
  },
};

export default queueManager;
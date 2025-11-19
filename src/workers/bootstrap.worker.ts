/**
 * Bootstrap worker for initial data load
 * Handles bulk ingestion of events and markets with proper coordination and monitoring
 */

import { Worker, Job } from 'bullmq';
import { queueManager, getDefaultBullMQConfig, getBullMQConnection } from '../config/bullmq';
import { createEventsQueue, createMarketsQueue } from '../queues';
import { createEventJobData, createMarketJobData, processBatchEvents, processBatchMarkets } from '../jobs';
import { PolymarketEvent, PolymarketMarket, JobResult, UUIDString, FetchEventsJobData } from '../types';
import { getEventsDatabaseService, getMarketsDatabaseService } from '../services/database';
import { logger, createComponentLogger, createJobLogger } from '../utils/logger';
import { retry, defaultRetryCondition } from '../utils/retry';
import { createDefaultIdempotencyManager } from '../utils/idempotency';
import { fetchEventsFromAPI } from '../services/api';

// =============================================================================
// Bootstrap Configuration
// =============================================================================

export interface BootstrapConfig {
  batchSize?: number;
  concurrency?: number;
  enableIdempotency?: boolean;
  idempotencyTtl?: number;
  dryRun?: boolean;
  skipValidation?: boolean;
  continueOnError?: boolean;
  maxRetries?: number;
  retryDelay?: number;
  progressReporting?: boolean;
  healthCheckInterval?: number;
  memoryThreshold?: number; // MB
  processingTimeout?: number; // ms
}

export interface BootstrapJobData {
  type: 'bootstrap-events' | 'bootstrap-markets' | 'full-bootstrap';
  params?: {
    limit?: number;
    offset?: number;
    category?: string;
    active?: boolean;
    eventId?: string;
    eventIds?: string[];
  };
  config?: BootstrapConfig;
  metadata?: Record<string, any>;
}

export interface BootstrapProgress {
  type: string;
  totalItems?: number;
  processedItems: number;
  successfulItems: number;
  failedItems: number;
  processingRate?: number; // items per second
  estimatedTimeRemaining?: number; // seconds
  startTime: Date;
  currentBatch?: number;
  totalBatches?: number;
  memoryUsage?: NodeJS.MemoryUsage;
  errors?: string[];
}

export interface BootstrapResult {
  success: boolean;
  type: string;
  totalProcessed: number;
  totalSuccessful: number;
  totalFailed: number;
  processingTime: number;
  errors: string[];
  warnings?: string[];
  summary: {
    eventsProcessed?: number;
    marketsProcessed?: number;
    avgProcessingTime?: number;
    memoryPeak?: number; // MB
  };
}

// =============================================================================
// Bootstrap Worker Class
// =============================================================================

export class BootstrapWorker {
  private worker: Worker<BootstrapJobData>;
  private config: Required<BootstrapConfig>;
  private logger = createComponentLogger('bootstrap-worker');
  private isRunning = false;
  private isShuttingDown = false;
  private activeJobs: Map<string, BootstrapProgress> = new Map();
  private memoryMonitor?: NodeJS.Timeout;

  constructor(config: BootstrapConfig = {}) {
    this.config = {
      batchSize: config.batchSize || 100,
      concurrency: config.concurrency || 3,
      enableIdempotency: config.enableIdempotency !== false,
      idempotencyTtl: config.idempotencyTtl || 7200, // 2 hours for bootstrap
      dryRun: config.dryRun || false,
      skipValidation: config.skipValidation || false,
      continueOnError: config.continueOnError || false,
      maxRetries: config.maxRetries || 5,
      retryDelay: config.retryDelay || 5000,
      progressReporting: config.progressReporting !== false,
      healthCheckInterval: config.healthCheckInterval || 30000,
      memoryThreshold: config.memoryThreshold || 1024, // 1GB
      processingTimeout: config.processingTimeout || 300000, // 5 minutes
    };

    this.worker = this.createWorker();
    this.setupEventListeners();
    this.startMemoryMonitoring();

    this.logger.info('Bootstrap worker initialized', {
      context: {
        batchSize: this.config.batchSize,
        concurrency: this.config.concurrency,
        enableIdempotency: this.config.enableIdempotency,
        dryRun: this.config.dryRun,
        memoryThreshold: this.config.memoryThreshold,
      },
    });
  }

  /**
   * Creates the BullMQ worker with optimized configuration
   */
  private createWorker(): Worker<BootstrapJobData> {
    const bullMQConfig = getDefaultBullMQConfig();
    const redisConnection = getBullMQConnection();

    return new Worker(
      'bootstrap-worker',
      this.jobProcessor.bind(this),
      {
        connection: redisConnection as any,
        concurrency: 1, // Bootstrap jobs should run one at a time
        stalledInterval: 60000,
        maxStalledCount: 1,
                removeOnComplete: { count: 10 },
        removeOnFail: { count: 5 },
      }
    );
  }

  /**
   * Main job processor for bootstrap operations
   */
  private async jobProcessor(job: Job<BootstrapJobData>): Promise<BootstrapResult> {
    const jobId = job.id || 'unknown';
    const jobData = job.data;
    const jobLogger = createJobLogger(jobId, 'bootstrap-worker');

    jobLogger.info('Starting bootstrap job', {
      context: {
        type: jobData.type,
        params: jobData.params,
        dryRun: this.config.dryRun,
      },
    });

    const progress: BootstrapProgress = {
      type: jobData.type,
      processedItems: 0,
      successfulItems: 0,
      failedItems: 0,
      startTime: new Date(),
      errors: [],
    };

    this.activeJobs.set(jobId, progress);

    try {
      let result: BootstrapResult;

      switch (jobData.type) {
        case 'bootstrap-events':
          result = await this.bootstrapEvents(jobData, progress, jobLogger);
          break;
        case 'bootstrap-markets':
          result = await this.bootstrapMarkets(jobData, progress, jobLogger);
          break;
        case 'full-bootstrap':
          result = await this.fullBootstrap(jobData, progress, jobLogger);
          break;
        default:
          throw new Error(`Unknown bootstrap job type: ${jobData.type}`);
      }

      jobLogger.info('Bootstrap job completed', {
        context: {
          type: jobData.type,
          success: result.success,
          totalProcessed: result.totalProcessed,
          totalSuccessful: result.totalSuccessful,
          totalFailed: result.totalFailed,
          processingTime: result.processingTime,
        },
      });

      return result;

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);
      jobLogger.error('Bootstrap job failed', error instanceof Error ? error : new Error(errorMessage));

      const result: BootstrapResult = {
        success: false,
        type: jobData.type,
        totalProcessed: progress.processedItems,
        totalSuccessful: progress.successfulItems,
        totalFailed: progress.failedItems,
        processingTime: Date.now() - progress.startTime.getTime(),
        errors: progress.errors?.length > 0 ? progress.errors : [errorMessage],
        summary: {
          eventsProcessed: jobData.type === 'bootstrap-events' ? progress.processedItems : undefined,
          marketsProcessed: jobData.type === 'bootstrap-markets' ? progress.processedItems : undefined,
          avgProcessingTime: progress.processedItems > 0 ? (Date.now() - progress.startTime.getTime()) / progress.processedItems : undefined,
        },
      };

      throw error;

    } finally {
      this.activeJobs.delete(jobId);
    }
  }

  /**
   * Boots up events data
   */
  private async bootstrapEvents(
    jobData: BootstrapJobData,
    progress: BootstrapProgress,
    jobLogger: any
  ): Promise<BootstrapResult> {
    const startTime = Date.now();
    const eventsService = getEventsDatabaseService();
    const params = jobData.params || {};

    jobLogger.info('Starting events bootstrap', {
      context: { params },
    });

    try {
      // Fetch events from API or use provided data
      let events: PolymarketEvent[];

      if (jobData.metadata?.events) {
        events = jobData.metadata.events;
        jobLogger.info('Using provided events data', {
          context: { count: events.length },
        });
      } else {
        events = await this.fetchEvents(params, jobLogger);
        progress.totalItems = events.length;
      }

      if (events.length === 0) {
        return {
          success: true,
          type: 'bootstrap-events',
          totalProcessed: 0,
          totalSuccessful: 0,
          totalFailed: 0,
          processingTime: Date.now() - startTime,
          errors: [],
          summary: { eventsProcessed: 0 },
        };
      }

      // Setup idempotency for bootstrap
      const idempotencyKey = `bootstrap-events-${JSON.stringify(params)}`;
      const idempotencyManager = createDefaultIdempotencyManager({
        ttlSeconds: this.config.idempotencyTtl,
        keyPrefix: 'bootstrap:',
      });

      if (this.config.enableIdempotency) {
        const duplicateCheck = await idempotencyManager.checkDuplicate(idempotencyKey);
        if (duplicateCheck.isDuplicate && duplicateCheck.record?.status === 'completed') {
          jobLogger.info('Events bootstrap already completed (idempotent)');
          return {
            success: true,
            type: 'bootstrap-events',
            totalProcessed: events.length,
            totalSuccessful: events.length,
            totalFailed: 0,
            processingTime: Date.now() - startTime,
            errors: [],
            summary: { eventsProcessed: events.length },
          };
        }
      }

      // Process events in batches
      const jobConfig = {
        enableIdempotency: this.config.enableIdempotency,
        validateEvent: !this.config.skipValidation,
        dryRun: this.config.dryRun,
      };

      const batchResult = await processBatchEvents(
        events.map(event => createEventJobData(event, jobConfig)),
        jobConfig
      );

      // Update progress
      progress.processedItems = batchResult.summary.total;
      progress.successfulItems = batchResult.summary.successful;
      progress.failedItems = batchResult.summary.failed;

      const processingTime = Date.now() - startTime;

      // Update idempotency record
      if (this.config.enableIdempotency) {
        await idempotencyManager.completeRecord(idempotencyKey, batchResult);
      }

      const result: BootstrapResult = {
        success: batchResult.summary.failed === 0 || this.config.continueOnError,
        type: 'bootstrap-events',
        totalProcessed: batchResult.summary.total,
        totalSuccessful: batchResult.summary.successful,
        totalFailed: batchResult.summary.failed,
        processingTime,
        errors: batchResult.results
          .filter(r => !r.success)
          .flatMap(r => r.errors || []),
        summary: {
          eventsProcessed: batchResult.summary.successful,
          avgProcessingTime: batchResult.summary.processingTime / batchResult.summary.total,
        },
      };

      return result;

    } catch (error) {
      throw error;
    }
  }

  /**
   * Boots up markets data
   */
  private async bootstrapMarkets(
    jobData: BootstrapJobData,
    progress: BootstrapProgress,
    jobLogger: any
  ): Promise<BootstrapResult> {
    const startTime = Date.now();
    const marketsService = getMarketsDatabaseService();
    const params = jobData.params || {};

    jobLogger.info('Starting markets bootstrap', {
      context: { params },
    });

    try {
      // Fetch markets from API or use provided data
      let marketData: Array<{ market: PolymarketMarket; eventId: UUIDString }>;

      if (jobData.metadata?.markets) {
        marketData = jobData.metadata.markets;
        jobLogger.info('Using provided markets data', {
          context: { count: marketData.length },
        });
      } else {
        marketData = await this.fetchMarkets(params, jobLogger);
        progress.totalItems = marketData.length;
      }

      if (marketData.length === 0) {
        return {
          success: true,
          type: 'bootstrap-markets',
          totalProcessed: 0,
          totalSuccessful: 0,
          totalFailed: 0,
          processingTime: Date.now() - startTime,
          errors: [],
          summary: { marketsProcessed: 0 },
        };
      }

      // Setup idempotency for bootstrap
      const idempotencyKey = `bootstrap-markets-${JSON.stringify(params)}`;
      const idempotencyManager = createDefaultIdempotencyManager({
        ttlSeconds: this.config.idempotencyTtl,
        keyPrefix: 'bootstrap:',
      });

      if (this.config.enableIdempotency) {
        const duplicateCheck = await idempotencyManager.checkDuplicate(idempotencyKey);
        if (duplicateCheck.isDuplicate && duplicateCheck.record?.status === 'completed') {
          jobLogger.info('Markets bootstrap already completed (idempotent)');
          return {
            success: true,
            type: 'bootstrap-markets',
            totalProcessed: marketData.length,
            totalSuccessful: marketData.length,
            totalFailed: 0,
            processingTime: Date.now() - startTime,
            errors: [],
            summary: { marketsProcessed: marketData.length },
          };
        }
      }

      // Process markets in batches
      const jobConfig = {
        enableIdempotency: this.config.enableIdempotency,
        validateMarket: !this.config.skipValidation,
        validateEvent: !this.config.skipValidation,
        dryRun: this.config.dryRun,
        cascadeEventUpdate: true,
      };

      const batchResult = await processBatchMarkets(
        marketData.map(({ market, eventId }) => createMarketJobData(market, eventId, jobConfig)),
        jobConfig
      );

      // Update progress
      progress.processedItems = batchResult.summary.total;
      progress.successfulItems = batchResult.summary.successful;
      progress.failedItems = batchResult.summary.failed;

      const processingTime = Date.now() - startTime;

      // Update idempotency record
      if (this.config.enableIdempotency) {
        await idempotencyManager.completeRecord(idempotencyKey, batchResult);
      }

      const result: BootstrapResult = {
        success: batchResult.summary.failed === 0 || this.config.continueOnError,
        type: 'bootstrap-markets',
        totalProcessed: batchResult.summary.total,
        totalSuccessful: batchResult.summary.successful,
        totalFailed: batchResult.summary.failed,
        processingTime,
        errors: batchResult.results
          .filter(r => !r.success)
          .flatMap(r => r.errors || []),
        summary: {
          marketsProcessed: batchResult.summary.successful,
          avgProcessingTime: batchResult.summary.processingTime / batchResult.summary.total,
        },
      };

      return result;

    } catch (error) {
      throw error;
    }
  }

  /**
   * Performs full bootstrap (events + markets)
   */
  private async fullBootstrap(
    jobData: BootstrapJobData,
    progress: BootstrapProgress,
    jobLogger: any
  ): Promise<BootstrapResult> {
    const startTime = Date.now();
    const results: BootstrapResult[] = [];

    jobLogger.info('Starting full bootstrap (events + markets)');

    try {
      // Step 1: Bootstrap events
      jobLogger.info('Step 1: Bootstrapping events');
      const eventsResult = await this.bootstrapEvents(
        { ...jobData, type: 'bootstrap-events' },
        { ...progress, type: 'bootstrap-events' },
        jobLogger
      );
      results.push(eventsResult);

      // Step 2: Bootstrap markets
      jobLogger.info('Step 2: Bootstrapping markets');
      const marketsResult = await this.bootstrapMarkets(
        { ...jobData, type: 'bootstrap-markets' },
        { ...progress, type: 'bootstrap-markets' },
        jobLogger
      );
      results.push(marketsResult);

      // Combine results
      const totalProcessed = results.reduce((sum, r) => sum + r.totalProcessed, 0);
      const totalSuccessful = results.reduce((sum, r) => sum + r.totalSuccessful, 0);
      const totalFailed = results.reduce((sum, r) => sum + r.totalFailed, 0);
      const allErrors = results.flatMap(r => r.errors);

      const processingTime = Date.now() - startTime;

      const result: BootstrapResult = {
        success: totalFailed === 0 || this.config.continueOnError,
        type: 'full-bootstrap',
        totalProcessed,
        totalSuccessful,
        totalFailed,
        processingTime,
        errors: allErrors,
        summary: {
          eventsProcessed: results[0]?.summary?.eventsProcessed || 0,
          marketsProcessed: results[1]?.summary?.marketsProcessed || 0,
          avgProcessingTime: processingTime / totalProcessed,
          memoryPeak: this.getPeakMemoryUsage(),
        },
      };

      jobLogger.info('Full bootstrap completed', {
        context: {
          eventsProcessed: result.summary?.eventsProcessed,
          marketsProcessed: result.summary?.marketsProcessed,
          totalProcessed,
          totalSuccessful,
          totalFailed,
          processingTime,
        },
      });

      return result;

    } catch (error) {
      throw error;
    }
  }

  /**
   * Fetches events from API with retry logic
   */
  private async fetchEvents(params: any, jobLogger: any): Promise<PolymarketEvent[]> {
    return await retry(
      async () => {
        const response = await fetchEventsFromAPI(params);
        if (!response.success || !response.data) {
          throw new Error(response.error || 'Failed to fetch events from API');
        }
        return response.data;
      },
      {
        maxAttempts: this.config.maxRetries,
        baseDelay: this.config.retryDelay,
        retryCondition: defaultRetryCondition,
        name: 'fetch-events-for-bootstrap',
      }
    );
  }

  /**
   * Fetches markets from API with retry logic
   */
  private async fetchMarkets(params: any, jobLogger: any): Promise<Array<{ market: PolymarketMarket; eventId: UUIDString }>> {
    // This would typically involve fetching events first, then their markets
    // For now, we'll return an empty array as this would need specific API endpoints
    jobLogger.warn('Market fetching not implemented in bootstrap worker');
    return [];
  }

  /**
   * Sets up event listeners for the worker
   */
  private setupEventListeners(): void {
    this.worker.on('ready', () => {
      this.isRunning = true;
      this.logger.info('Bootstrap worker ready');
    });

    this.worker.on('error', (error) => {
      this.logger.error('Bootstrap worker error', error instanceof Error ? error : new Error(String(error)));
    });

    this.worker.on('completed', (job, result) => {
      this.logger.info('Bootstrap job completed', {
        context: {
          jobId: job.id,
          type: result.type,
          success: result.success,
          totalProcessed: result.totalProcessed,
        },
      });
    });

    this.worker.on('failed', (job, error) => {
      this.logger.error('Bootstrap job failed', error instanceof Error ? error : new Error(String(error)), {
        context: {
          jobId: job?.id,
          type: job?.data?.type,
        },
      });
    });

    // Process-level events for graceful shutdown
    process.on('SIGTERM', () => this.gracefulShutdown('SIGTERM'));
    process.on('SIGINT', () => this.gracefulShutdown('SIGINT'));
    process.on('SIGUSR2', () => this.gracefulShutdown('SIGUSR2'));
  }

  /**
   * Starts memory monitoring
   */
  private startMemoryMonitoring(): void {
    if (this.config.healthCheckInterval > 0) {
      this.memoryMonitor = setInterval(() => {
        const memUsage = process.memoryUsage();
        const memUsageMB = memUsage.heapUsed / 1024 / 1024;

        if (memUsageMB > this.config.memoryThreshold) {
          this.logger.warn('High memory usage detected', {
            context: {
              currentUsageMB: Math.round(memUsageMB),
              thresholdMB: this.config.memoryThreshold,
              activeJobs: this.activeJobs.size,
            },
          });

          // Could implement memory cleanup strategies here
          if (this.activeJobs.size === 0 && memUsageMB > this.config.memoryThreshold * 1.5) {
            this.logger.warn('Considering worker restart due to memory pressure');
          }
        }
      }, this.config.healthCheckInterval);
    }
  }

  /**
   * Gets peak memory usage
   */
  private getPeakMemoryUsage(): number {
    return Math.round((process.memoryUsage().heapUsed || 0) / 1024 / 1024);
  }

  /**
   * Starts the worker
   */
  async start(): Promise<void> {
    if (this.isRunning) {
      this.logger.warn('Bootstrap worker is already running');
      return;
    }

    try {
      await this.worker.waitUntilReady();
      this.logger.info('Bootstrap worker started successfully');
    } catch (error) {
      this.logger.error('Failed to start bootstrap worker', error instanceof Error ? error : new Error(String(error)));
      throw error;
    }
  }

  /**
   * Stops the worker gracefully
   */
  async stop(): Promise<void> {
    if (!this.isRunning) {
      this.logger.warn('Bootstrap worker is not running');
      return;
    }

    this.isShuttingDown = true;
    this.logger.info('Stopping bootstrap worker gracefully');

    try {
      if (this.memoryMonitor) {
        clearInterval(this.memoryMonitor);
      }

      await this.worker.close();
      this.isRunning = false;
      this.logger.info('Bootstrap worker stopped successfully');
    } catch (error) {
      this.logger.error('Error during bootstrap worker shutdown', error instanceof Error ? error : new Error(String(error)));
      throw error;
    }
  }

  /**
   * Handles graceful shutdown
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
   * Gets current bootstrap progress
   */
  getProgress(): Record<string, BootstrapProgress> {
    const progress: Record<string, BootstrapProgress> = {};
    this.activeJobs.forEach((value, key) => {
      progress[key] = {
        ...value,
        memoryUsage: process.memoryUsage(),
      };
    });
    return progress;
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

let _bootstrapWorker: BootstrapWorker | null = null;

/**
 * Creates a new bootstrap worker instance
 */
export function createBootstrapWorker(config?: BootstrapConfig): BootstrapWorker {
  return new BootstrapWorker(config);
}

/**
 * Gets the singleton bootstrap worker instance
 */
export function getBootstrapWorker(config?: BootstrapConfig): BootstrapWorker {
  if (_bootstrapWorker === null) {
    _bootstrapWorker = createBootstrapWorker(config);
  }
  return _bootstrapWorker;
}

/**
 * Starts the bootstrap worker
 */
export async function startBootstrapWorker(config?: BootstrapConfig): Promise<BootstrapWorker> {
  const worker = getBootstrapWorker(config);
  await worker.start();
  return worker;
}

/**
 * Stops the bootstrap worker
 */
export async function stopBootstrapWorker(): Promise<void> {
  if (_bootstrapWorker !== null) {
    await _bootstrapWorker.stop();
    _bootstrapWorker = null;
  }
}

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Creates a bootstrap job for events
 */
export function createEventsBootstrapJob(
  params?: FetchEventsJobData,
  config?: BootstrapConfig,
  metadata?: Record<string, any>
): BootstrapJobData {
  return {
    type: 'bootstrap-events',
    params,
    config,
    metadata,
  };
}

/**
 * Creates a bootstrap job for markets
 */
export function createMarketsBootstrapJob(
  params?: any,
  config?: BootstrapConfig,
  metadata?: Record<string, any>
): BootstrapJobData {
  return {
    type: 'bootstrap-markets',
    params,
    config,
    metadata,
  };
}

/**
 * Creates a full bootstrap job
 */
export function createFullBootstrapJob(
  params?: FetchEventsJobData,
  config?: BootstrapConfig,
  metadata?: Record<string, any>
): BootstrapJobData {
  return {
    type: 'full-bootstrap',
    params,
    config,
    metadata,
  };
}

// =============================================================================
// Exports
// =============================================================================

export default {
  BootstrapWorker,
  createBootstrapWorker,
  getBootstrapWorker,
  startBootstrapWorker,
  stopBootstrapWorker,
  createEventsBootstrapJob,
  createMarketsBootstrapJob,
  createFullBootstrapJob,
};
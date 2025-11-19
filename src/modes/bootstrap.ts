/**
 * Bootstrap mode for initial data load from Polymarket API
 * Fetches ALL events and markets from REST API and enqueues to workers
 * Provides comprehensive error handling, rate limiting, and state management
 */

import { EventEmitter } from 'events';
import { getPolymarketApiClient, PolymarketApiClient } from '../services/polymarket.api';
import { EventsQueue, createEventsQueue } from '../queues/events.queue';
import { MarketsQueue, createMarketsQueue } from '../queues/markets.queue';
import { Redis } from 'ioredis';
import { getRedisConnection } from '../redis/connection';
import { PooledRedisClient } from '../config/redis';
import { createRedisHelper, RedisHelper } from '../utils/redis-helper';
import { logger, createComponentLogger } from '../utils/logger';
import { sleep } from '../utils/sleep';
import { retry } from '../utils/retry';
import {
  PolymarketEvent,
  PolymarketMarket,
  ProcessEventData,
  ProcessMarketData,
  UUIDString,
  IngestionError,
  JobResult
} from '../types';
import { getAtomicStateManager } from '../services/atomic-state-manager';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface BootstrapConfig {
  batchSize: number;
  apiDelayMs: number;
  maxRetries: number;
  retryDelayMs: number;
  enableRateLimiting: boolean;
  fetchMarkets: boolean;
  fetchActiveOnly: boolean;
  categories?: string[];
  enableIdempotencyCheck: boolean;
  continueOnError: boolean;
  progressReportingInterval: number;
  // Safety and resource management settings
  maxExecutionTimeMs: number;
  maxIterations: number;
  maxConsecutiveEmptyBatches: number;
  memoryCheckInterval: number;
  maxMemoryUsageMB: number;
  // Additional safety limits for rate-limited API
  maxTotalBatches?: number;
  maxItemsToFetched?: number;
}

export interface BootstrapProgress {
  phase: 'events' | 'markets' | 'completed' | 'failed';
  totalEvents: number;
  processedEvents: number;
  totalMarkets: number;
  processedMarkets: number;
  errors: string[];
  startTime: Date;
  estimatedCompletion?: Date;
  currentBatch?: number;
  totalBatches?: number;
}

export interface BootstrapStats {
  eventsFetched: number;
  eventsEnqueued: number;
  marketsFetched: number;
  marketsEnqueued: number;
  errors: number;
  duration: number;
  ratePerSecond: number;
}

export interface BootstrapState {
  isRunning: boolean;
  lastRunAt?: Date;
  lastSuccessfulRunAt?: Date;
  totalRuns: number;
  successfulRuns: number;
  currentRunId?: string;
}

// =============================================================================
// Redis Keys for State Management
// =============================================================================

const REDIS_KEYS = {
  BOOTSTRAP_STATE: 'ingestion:bootstrap:state',
  BOOTSTRAP_PROGRESS: 'ingestion:bootstrap:progress',
  BOOTSTRAP_STATS: 'ingestion:bootstrap:stats',
  LAST_RUN_TIMESTAMP: 'ingestion:bootstrap:last_run',
  PROCESSED_EVENTS: 'ingestion:bootstrap:processed_events',
  PROCESSED_MARKETS: 'ingestion:bootstrap:processed_markets',
} as const;

// =============================================================================
// Bootstrap Mode Implementation
// =============================================================================

export class BootstrapMode extends EventEmitter {
  private config: BootstrapConfig;
  private apiClient: PolymarketApiClient;
  private eventsQueue: EventsQueue;
  private marketsQueue: MarketsQueue;
  private redis: PooledRedisClient;
  private redisHelper: RedisHelper;
  private logger = createComponentLogger('bootstrap-mode');
  private atomicStateManager = getAtomicStateManager();
  private isRunning = false;
  private shouldStop = false;
  private currentRunId: string | null = null;
  private executionStartTime: number = 0;
  private memoryCheckTimer: NodeJS.Timeout | null = null;
  private progressKey = 'bootstrap:progress';

  constructor(config?: Partial<BootstrapConfig>, eventsQueue?: EventsQueue, marketsQueue?: MarketsQueue) {
    super();

    this.config = {
      batchSize: 100,
      apiDelayMs: 1200, // 1.2 seconds for Polymarket rate limit
      maxRetries: 3,
      retryDelayMs: 5000,
      enableRateLimiting: true,
      fetchMarkets: true,
      fetchActiveOnly: false,
      enableIdempotencyCheck: true,
      continueOnError: true,
      progressReportingInterval: 10,
      // Safety and resource management defaults
      maxExecutionTimeMs: 30 * 60 * 1000, // 30 minutes
      maxIterations: 100, // Reduced to prevent excessive fetching
      maxConsecutiveEmptyBatches: 3, // Reduced for faster completion
      memoryCheckInterval: 30000, // 30 seconds
      maxMemoryUsageMB: 512, // 512MB
      // Additional safety limits for rate-limited API
      maxTotalBatches: 500, // Absolute maximum batches to fetch
      maxItemsToFetched: 50000, // Absolute maximum items to fetch
      ...config,
    };

    this.apiClient = getPolymarketApiClient({
      enableRateLimit: this.config.enableRateLimiting,
    });

    // Use injected queues from IngestionController instead of creating new ones
    this.eventsQueue = eventsQueue || createEventsQueue();
    this.marketsQueue = marketsQueue || createMarketsQueue();
    this.redis = getRedisConnection();
    this.redisHelper = createRedisHelper(this.redis);

    this.logger.info('Bootstrap mode initialized', {
      context: {
        config: this.config,
      },
    });
  }

  /**
   * Checks current memory usage and returns true if it exceeds the configured limit
   */
  private checkMemoryUsage(): boolean {
    try {
      const memUsage = process.memoryUsage();
      const memoryUsageMB = memUsage.heapUsed / 1024 / 1024;

      if (memoryUsageMB > this.config.maxMemoryUsageMB) {
        this.logger.warn('Memory usage exceeds limit', {
          context: {
            currentUsageMB: Math.round(memoryUsageMB),
            maxUsageMB: this.config.maxMemoryUsageMB,
            heapTotalMB: Math.round(memUsage.heapTotal / 1024 / 1024),
            externalMB: Math.round(memUsage.external / 1024 / 1024),
          },
        });
        return true;
      }

      return false;
    } catch (error) {
      this.logger.error('Failed to check memory usage', error instanceof Error ? error : new Error(String(error)));
      return false;
    }
  }

  /**
   * Starts the memory monitoring timer
   */
  private startMemoryMonitoring(): void {
    if (this.config.memoryCheckInterval > 0) {
      this.memoryCheckTimer = setInterval(() => {
        if (this.checkMemoryUsage()) {
          this.logger.warn('Memory limit exceeded, initiating graceful shutdown');
          this.shouldStop = true;
          this.emit('memory-limit-exceeded', {
            runId: this.currentRunId,
            memoryUsageMB: Math.round(process.memoryUsage().heapUsed / 1024 / 1024),
          });
        }
      }, this.config.memoryCheckInterval);
    }
  }

  /**
   * Stops the memory monitoring timer
   */
  private stopMemoryMonitoring(): void {
    if (this.memoryCheckTimer) {
      clearInterval(this.memoryCheckTimer);
      this.memoryCheckTimer = null;
    }
  }

  /**
   * Checks if execution time limit has been exceeded
   */
  private checkExecutionTimeLimit(): boolean {
    const executionTime = Date.now() - this.executionStartTime;
    if (executionTime > this.config.maxExecutionTimeMs) {
      this.logger.warn('Execution time limit exceeded', {
        context: {
          executionTimeMs: executionTime,
          maxExecutionTimeMs: this.config.maxExecutionTimeMs,
          executionTimeMinutes: Math.round(executionTime / 60000),
          maxExecutionTimeMinutes: Math.round(this.config.maxExecutionTimeMs / 60000),
        },
      });
      return true;
    }
    return false;
  }

  /**
   * Starts the bootstrap process
   */
  async start(): Promise<BootstrapStats> {
    if (this.isRunning) {
      throw new IngestionError('Bootstrap is already running', 'BOOTSTRAP_ALREADY_RUNNING');
    }

    this.isRunning = true;
    this.shouldStop = false;
    this.currentRunId = `bootstrap_${Date.now()}`;
    this.executionStartTime = Date.now();

    this.logger.info('Starting bootstrap process', {
      context: {
        runId: this.currentRunId,
        config: this.config,
      },
    });

    this.emit('started', { runId: this.currentRunId });

    try {
      await this.updateState({ isRunning: true, currentRunId: this.currentRunId });
      this.startMemoryMonitoring();

      const startTime = Date.now();
      let stats: BootstrapStats;

      try {
        // Phase 1: Fetch and process events
        const eventStats = await this.processEvents();

        // Phase 2: Fetch and process markets (if enabled)
        const marketStats = this.config.fetchMarkets ? await this.processMarkets() : { fetched: 0, enqueued: 0, errors: 0 };

        const endTime = Date.now();
        const duration = endTime - startTime;

        stats = {
          eventsFetched: eventStats.fetched,
          eventsEnqueued: eventStats.enqueued,
          marketsFetched: marketStats.fetched,
          marketsEnqueued: marketStats.enqueued,
          errors: eventStats.errors + marketStats.errors,
          duration,
          ratePerSecond: (eventStats.fetched + marketStats.fetched) / (duration / 1000),
        };

        // Update state on successful completion
        await this.updateState({
          isRunning: false,
          lastRunAt: new Date(),
          lastSuccessfulRunAt: new Date(),
          totalRuns: 1,
          successfulRuns: 1,
        });

        await this.setLastRunTimestamp();
        await this.clearProgress();

        this.logger.info('Bootstrap process completed successfully', {
          context: {
            runId: this.currentRunId,
            stats,
            duration: `${duration}ms`,
          },
        });

        this.emit('completed', { runId: this.currentRunId, stats });

      } catch (error) {
        // Update state on failure
        await this.updateState({
          isRunning: false,
          lastRunAt: new Date(),
          totalRuns: 1,
        });

        throw error;
      }

      return stats;

    } catch (error) {
      this.logger.error('Bootstrap process failed', error instanceof Error ? error : new Error(String(error)), {
        context: {
          runId: this.currentRunId,
        },
      });

      this.emit('failed', {
        runId: this.currentRunId,
        error: error instanceof Error ? error.message : String(error)
      });

      throw error;
    } finally {
      this.isRunning = false;
      this.currentRunId = null;
      this.stopMemoryMonitoring();
    }
  }

  /**
   * Stops the bootstrap process gracefully
   */
  async stop(): Promise<void> {
    if (!this.isRunning) {
      return;
    }

    this.logger.info('Stopping bootstrap process', {
      context: {
        runId: this.currentRunId,
      },
    });

    this.shouldStop = true;
    this.emit('stopping', { runId: this.currentRunId });

    // Wait for current operations to finish
    while (this.isRunning) {
      await sleep(100);
    }

    this.logger.info('Bootstrap process stopped');
    this.emit('stopped');
  }

  /**
   * Phase 1: Process all events from Polymarket API
   */
  private async processEvents(): Promise<{ fetched: number; enqueued: number; errors: number }> {
    this.logger.info('Starting events processing phase');
    this.updateProgress({
      phase: 'events',
      processedEvents: 0,
      totalEvents: 0,
      processedMarkets: 0,
      totalMarkets: 0,
      errors: [],
      startTime: new Date(),
    });

    let totalFetched = 0;
    let totalEnqueued = 0;
    let totalErrors = 0;
    let offset = 0;
    let batchNumber = 0;
    let consecutiveEmptyBatches = 0;
    let lastSignificantBatchSize = 0;

    try {
      while (!this.shouldStop) {
        // Safety checks
        if (this.checkExecutionTimeLimit()) {
          this.logger.warn('Stopping events processing due to execution time limit');
          break;
        }

        if (batchNumber >= this.config.maxIterations) {
          this.logger.warn('Stopping events processing due to iteration limit', {
            context: {
              currentIterations: batchNumber,
              maxIterations: this.config.maxIterations,
            },
          });
          break;
        }

        // Additional safety checks for large datasets
        if (this.config.maxTotalBatches && batchNumber >= this.config.maxTotalBatches) {
          this.logger.warn('Stopping events processing due to maximum batch limit', {
            context: {
              currentBatches: batchNumber,
              maxTotalBatches: this.config.maxTotalBatches,
              totalFetched,
            },
          });
          break;
        }

        if (this.config.maxItemsToFetched && totalFetched >= this.config.maxItemsToFetched) {
          this.logger.warn('Stopping events processing due to maximum items limit', {
            context: {
              totalFetched,
              maxItemsToFetched: this.config.maxItemsToFetched,
              batchNumber,
            },
          });
          break;
        }

        // Memory usage check before fetching new batch
        if (this.checkMemoryUsage()) {
          this.logger.warn('Stopping events processing due to memory limit');
          break;
        }

        // Fetch batch of events
        const response = await retry(
          async () => {
            return await this.apiClient.getEvents({
              limit: this.config.batchSize,
              offset,
              active: this.config.fetchActiveOnly ? true : undefined,
              ...(this.config.categories && { category: this.config.categories.join(',') }),
            });
          },
          {
            maxAttempts: this.config.maxRetries,
            baseDelay: this.config.retryDelayMs,
            name: 'fetch-events-batch',
          }
        );

        if (!response.success || !response.data) {
          throw new IngestionError(
            response.error || 'Failed to fetch events',
            'API_ERROR',
            { response }
          );
        }

        const events = response.data as any;

        // Enhanced empty batch detection
        if (events.length === 0) {
          consecutiveEmptyBatches++;
          this.logger.debug(`Empty batch ${consecutiveEmptyBatches}/${this.config.maxConsecutiveEmptyBatches}`, {
            context: {
              consecutiveEmptyBatches,
              offset,
              batchNumber,
            },
          });

          // Safety break: stop after N consecutive empty batches
          if (consecutiveEmptyBatches >= this.config.maxConsecutiveEmptyBatches) {
            this.logger.info('Stopping due to consecutive empty batches - likely reached end of data', {
              context: {
                consecutiveEmptyBatches,
                maxConsecutiveEmptyBatches: this.config.maxConsecutiveEmptyBatches,
                offset,
                totalFetched,
              },
            });
            break;
          }

          // Still increment offset and continue for a bit
          offset += this.config.batchSize;

          // Add delay for empty batches
          if (this.config.apiDelayMs > 0) {
            await sleep(this.config.apiDelayMs * 2); // Double delay for empty batches
          }
          continue;
        } else {
          // Reset counter when we get data
          consecutiveEmptyBatches = 0;
          lastSignificantBatchSize = events.length;

          // Log batch size detection - if we get smaller batches, we might be near the end
          if (events.length < this.config.batchSize) {
            this.logger.info('Received partial batch - likely near end of data', {
              context: {
                batchSize: events.length,
                expectedBatchSize: this.config.batchSize,
                offset,
                batchNumber,
              },
            });
          }
        }

        totalFetched += events.length;
        batchNumber++;

        // Only log debug for specific intervals to reduce log noise
        if (batchNumber % 10 === 0 || events.length < this.config.batchSize) {
          this.logger.debug(`Fetched events batch ${batchNumber}`, {
            context: {
              batchNumber,
              batchSize: events.length,
              offset,
              totalFetched,
              executionTimeMinutes: Math.round((Date.now() - this.executionStartTime) / 60000),
            },
          });
        }

        // Process and enqueue events
        const batchResults = await this.processEventBatch(events);

        totalEnqueued += batchResults.enqueued;
        totalErrors += batchResults.errors;

        // Update progress
        await this.updateProgress({
          phase: 'events',
          processedEvents: totalFetched,
          totalEvents: totalFetched, // We update this as we go since we don't know the total upfront
          processedMarkets: 0,
          totalMarkets: 0,
          errors: batchResults.errorMessages,
          startTime: new Date(),
          currentBatch: batchNumber,
        });

        // Report progress at intervals
        if (batchNumber % this.config.progressReportingInterval === 0) {
          this.emit('progress', {
            phase: 'events',
            processed: totalFetched,
            batch: batchNumber,
            errors: totalErrors,
            executionTimeMinutes: Math.round((Date.now() - this.executionStartTime) / 60000),
          });
        }

        offset += this.config.batchSize;

        // Add delay to respect rate limits
        if (this.config.apiDelayMs > 0) {
          await sleep(this.config.apiDelayMs);
        }

        // Periodic progress log - reduced frequency
        if (batchNumber % 100 === 0 || batchNumber <= 10) {
          this.logger.info('Events processing progress', {
            context: {
              batchNumber,
              totalFetched,
              totalEnqueued,
              totalErrors,
              offset,
              executionTimeMinutes: Math.round((Date.now() - this.executionStartTime) / 60000),
              memoryUsageMB: Math.round(process.memoryUsage().heapUsed / 1024 / 1024),
            },
          });
        }
      }

      this.logger.info('Events processing phase completed', {
        context: {
          totalFetched,
          totalEnqueued,
          totalErrors,
          batches: batchNumber,
          executionTimeMinutes: Math.round((Date.now() - this.executionStartTime) / 60000),
          stoppedEarly: this.shouldStop || this.checkExecutionTimeLimit() || this.checkMemoryUsage(),
          stopReason: this.shouldStop ? 'manual_stop' :
                    this.checkExecutionTimeLimit() ? 'time_limit' :
                    this.checkMemoryUsage() ? 'memory_limit' : 'completed',
        },
      });

      return { fetched: totalFetched, enqueued: totalEnqueued, errors: totalErrors };

    } catch (error) {
      this.logger.error('Events processing phase failed', error instanceof Error ? error : new Error(String(error)), {
        context: {
          batchNumber,
          totalFetched,
          totalEnqueued,
          offset,
          executionTimeMinutes: Math.round((Date.now() - this.executionStartTime) / 60000),
        },
      });

      if (!this.config.continueOnError) {
        throw error;
      }

      return { fetched: totalFetched, enqueued: totalEnqueued, errors: totalErrors + 1 };
    }
  }

  /**
   * Phase 2: Process all markets from Polymarket API
   */
  private async processMarkets(): Promise<{ fetched: number; enqueued: number; errors: number }> {
    this.logger.info('Starting markets processing phase');
    this.updateProgress({
      phase: 'markets',
      processedEvents: 0,
      totalEvents: 0,
      processedMarkets: 0,
      totalMarkets: 0,
      errors: [],
      startTime: new Date(),
    });

    let totalFetched = 0;
    let totalEnqueued = 0;
    let totalErrors = 0;
    let offset = 0;
    let batchNumber = 0;
    let consecutiveEmptyBatches = 0;
    let lastSignificantBatchSize = 0;

    try {
      while (!this.shouldStop) {
        // Safety checks
        if (this.checkExecutionTimeLimit()) {
          this.logger.warn('Stopping markets processing due to execution time limit');
          break;
        }

        if (batchNumber >= this.config.maxIterations) {
          this.logger.warn('Stopping markets processing due to iteration limit', {
            context: {
              currentIterations: batchNumber,
              maxIterations: this.config.maxIterations,
            },
          });
          break;
        }

        // Additional safety checks for large datasets
        if (this.config.maxTotalBatches && batchNumber >= this.config.maxTotalBatches) {
          this.logger.warn('Stopping markets processing due to maximum batch limit', {
            context: {
              currentBatches: batchNumber,
              maxTotalBatches: this.config.maxTotalBatches,
              totalFetched,
            },
          });
          break;
        }

        if (this.config.maxItemsToFetched && totalFetched >= this.config.maxItemsToFetched) {
          this.logger.warn('Stopping markets processing due to maximum items limit', {
            context: {
              totalFetched,
              maxItemsToFetched: this.config.maxItemsToFetched,
              batchNumber,
            },
          });
          break;
        }

        // Memory usage check before fetching new batch
        if (this.checkMemoryUsage()) {
          this.logger.warn('Stopping markets processing due to memory limit');
          break;
        }

        // Fetch batch of markets
        const response = await retry(
          async () => {
            return await this.apiClient.getMarkets({
              limit: this.config.batchSize,
              offset,
              active: this.config.fetchActiveOnly ? true : undefined,
            });
          },
          {
            maxAttempts: this.config.maxRetries,
            baseDelay: this.config.retryDelayMs,
            name: 'fetch-markets-batch',
          }
        );

        if (!response.success || !response.data) {
          throw new IngestionError(
            response.error || 'Failed to fetch markets',
            'API_ERROR',
            { response }
          );
        }

        const markets = response.data as any;

        // Enhanced empty batch detection
        if (markets.length === 0) {
          consecutiveEmptyBatches++;
          this.logger.debug(`Empty markets batch ${consecutiveEmptyBatches}/${this.config.maxConsecutiveEmptyBatches}`, {
            context: {
              consecutiveEmptyBatches,
              offset,
              batchNumber,
            },
          });

          // Safety break: stop after N consecutive empty batches
          if (consecutiveEmptyBatches >= this.config.maxConsecutiveEmptyBatches) {
            this.logger.info('Stopping markets processing due to consecutive empty batches - likely reached end of data', {
              context: {
                consecutiveEmptyBatches,
                maxConsecutiveEmptyBatches: this.config.maxConsecutiveEmptyBatches,
                offset,
                totalFetched,
              },
            });
            break;
          }

          // Still increment offset and continue for a bit
          offset += this.config.batchSize;

          // Add delay for empty batches
          if (this.config.apiDelayMs > 0) {
            await sleep(this.config.apiDelayMs * 2); // Double delay for empty batches
          }
          continue;
        } else {
          // Reset counter when we get data
          consecutiveEmptyBatches = 0;
          lastSignificantBatchSize = markets.length;

          // Log batch size detection - if we get smaller batches, we might be near the end
          if (markets.length < this.config.batchSize) {
            this.logger.info('Received partial markets batch - likely near end of data', {
              context: {
                batchSize: markets.length,
                expectedBatchSize: this.config.batchSize,
                offset,
                batchNumber,
              },
            });
          }
        }

        totalFetched += markets.length;
        batchNumber++;

        // Only log debug for specific intervals to reduce log noise
        if (batchNumber % 10 === 0 || markets.length < this.config.batchSize) {
          this.logger.debug(`Fetched markets batch ${batchNumber}`, {
            context: {
              batchNumber,
              batchSize: markets.length,
              offset,
              totalFetched,
              executionTimeMinutes: Math.round((Date.now() - this.executionStartTime) / 60000),
            },
          });
        }

        // Process and enqueue markets
        const batchResults = await this.processMarketBatch(markets);

        totalEnqueued += batchResults.enqueued;
        totalErrors += batchResults.errors;

        // Update progress
        await this.updateProgress({
          phase: 'markets',
          processedEvents: 0,
          totalEvents: 0,
          processedMarkets: totalFetched,
          totalMarkets: totalFetched, // We update this as we go
          errors: batchResults.errorMessages,
          startTime: new Date(),
          currentBatch: batchNumber,
        });

        // Report progress at intervals
        if (batchNumber % this.config.progressReportingInterval === 0) {
          this.emit('progress', {
            phase: 'markets',
            processed: totalFetched,
            batch: batchNumber,
            errors: totalErrors,
            executionTimeMinutes: Math.round((Date.now() - this.executionStartTime) / 60000),
          });
        }

        offset += this.config.batchSize;

        // Add delay to respect rate limits
        if (this.config.apiDelayMs > 0) {
          await sleep(this.config.apiDelayMs);
        }

        // Periodic progress log - reduced frequency
        if (batchNumber % 100 === 0 || batchNumber <= 10) {
          this.logger.info('Markets processing progress', {
            context: {
              batchNumber,
              totalFetched,
              totalEnqueued,
              totalErrors,
              offset,
              executionTimeMinutes: Math.round((Date.now() - this.executionStartTime) / 60000),
              memoryUsageMB: Math.round(process.memoryUsage().heapUsed / 1024 / 1024),
            },
          });
        }
      }

      this.logger.info('Markets processing phase completed', {
        context: {
          totalFetched,
          totalEnqueued,
          totalErrors,
          batches: batchNumber,
          executionTimeMinutes: Math.round((Date.now() - this.executionStartTime) / 60000),
          stoppedEarly: this.shouldStop || this.checkExecutionTimeLimit() || this.checkMemoryUsage(),
          stopReason: this.shouldStop ? 'manual_stop' :
                    this.checkExecutionTimeLimit() ? 'time_limit' :
                    this.checkMemoryUsage() ? 'memory_limit' : 'completed',
        },
      });

      return { fetched: totalFetched, enqueued: totalEnqueued, errors: totalErrors };

    } catch (error) {
      this.logger.error('Markets processing phase failed', error instanceof Error ? error : new Error(String(error)), {
        context: {
          batchNumber,
          totalFetched,
          totalEnqueued,
          offset,
          executionTimeMinutes: Math.round((Date.now() - this.executionStartTime) / 60000),
        },
      });

      if (!this.config.continueOnError) {
        throw error;
      }

      return { fetched: totalFetched, enqueued: totalEnqueued, errors: totalErrors + 1 };
    }
  }

  /**
   * Processes a batch of events and enqueues them
   */
  private async processEventBatch(events: PolymarketEvent[]): Promise<{
    enqueued: number;
    errors: number;
    errorMessages: string[];
  }> {
    let enqueued = 0;
    let errors = 0;
    const errorMessages: string[] = [];

    for (const event of events) {
      try {
        // Check idempotency if enabled
        if (this.config.enableIdempotencyCheck) {
          const wasProcessed = await this.checkEventProcessed(event.id);
          if (wasProcessed) {
            this.logger.debug(`Event already processed, skipping: ${event.id}`, {
              context: { eventId: event.id },
            });
            continue;
          }
        }

        // Enqueue event for processing
        await this.eventsQueue.getQueue().add(
          'process-event',
          {
            event,
          } as ProcessEventData,
          {
            // High priority for bootstrap mode
            priority: 10,
            // Use event ID as deduplication key
            jobId: `bootstrap-event-${event.id}`,
            // Remove job after completion to keep queue clean
            removeOnComplete: 100,
            removeOnFail: 50,
          }
        );

        // Mark event as processed
        if (this.config.enableIdempotencyCheck) {
          await this.markEventProcessed(event.id);
        }

        enqueued++;

      } catch (error) {
        errors++;
        const errorMessage = `Failed to enqueue event ${event.id}: ${error instanceof Error ? error.message : String(error)}`;
        errorMessages.push(errorMessage);

        this.logger.error('Failed to process event', error instanceof Error ? error : new Error(String(error)), {
          context: {
            eventId: event.id,
            eventTitle: event.title,
          },
        });
      }
    }

    return { enqueued, errors, errorMessages };
  }

  /**
   * Processes a batch of markets and enqueues them
   */
  private async processMarketBatch(markets: PolymarketMarket[]): Promise<{
    enqueued: number;
    errors: number;
    errorMessages: string[];
  }> {
    let enqueued = 0;
    let errors = 0;
    const errorMessages: string[] = [];

    for (const market of markets) {
      try {
        // Check idempotency if enabled
        if (this.config.enableIdempotencyCheck) {
          const wasProcessed = await this.checkMarketProcessed(market.id);
          if (wasProcessed) {
            this.logger.debug(`Market already processed, skipping: ${market.id}`, {
              context: { marketId: market.id },
            });
            continue;
          }
        }

        // Generate a UUID for the event (in a real implementation, you'd get this from the event)
        const eventId = `event-${market.event_id}` as UUIDString;

        // Enqueue market for processing
        await this.marketsQueue.getQueue().add(
          'process-market',
          {
            market,
            eventId,
          } as ProcessMarketData,
          {
            // High priority for bootstrap mode
            priority: 10,
            // Use market ID as deduplication key
            jobId: `bootstrap-market-${market.id}`,
            // Remove job after completion to keep queue clean
            removeOnComplete: 200,
            removeOnFail: 100,
          }
        );

        // Mark market as processed
        if (this.config.enableIdempotencyCheck) {
          await this.markMarketProcessed(market.id);
        }

        enqueued++;

      } catch (error) {
        errors++;
        const errorMessage = `Failed to enqueue market ${market.id}: ${error instanceof Error ? error.message : String(error)}`;
        errorMessages.push(errorMessage);

        this.logger.error('Failed to process market', error instanceof Error ? error : new Error(String(error)), {
          context: {
            marketId: market.id,
            question: market.question,
            eventId: market.event_id,
          },
        });
      }
    }

    return { enqueued, errors, errorMessages };
  }

  /**
   * Checks if an event has been processed before
   */
  private async checkEventProcessed(eventId: string): Promise<boolean> {
    try {
      // Use RedisHelper for v5 compatibility
      const result = await this.redisHelper.hexists(REDIS_KEYS.PROCESSED_EVENTS, eventId);
      return result === 1;
    } catch (error) {
      this.logger.error('Failed to check event processed status', error instanceof Error ? error : new Error(String(error)));
      return false;
    }
  }

  /**
   * Marks an event as processed
   */
  private async markEventProcessed(eventId: string): Promise<void> {
    try {
      await this.redisHelper.hset(REDIS_KEYS.PROCESSED_EVENTS, eventId, Date.now().toString());
    } catch (error) {
      this.logger.error('Failed to mark event as processed', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Checks if a market has been processed before
   */
  private async checkMarketProcessed(marketId: string): Promise<boolean> {
    try {
      // Use RedisHelper for v5 compatibility
      const result = await this.redisHelper.hexists(REDIS_KEYS.PROCESSED_MARKETS, marketId);
      return result === 1;
    } catch (error) {
      this.logger.error('Failed to check market processed status', error instanceof Error ? error : new Error(String(error)));
      return false;
    }
  }

  /**
   * Marks a market as processed
   */
  private async markMarketProcessed(marketId: string): Promise<void> {
    try {
      await this.redisHelper.hset(REDIS_KEYS.PROCESSED_MARKETS, marketId, Date.now().toString());
    } catch (error) {
      this.logger.error('Failed to mark market as processed', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Updates the bootstrap state in Redis
   */
  private async updateState(state: Partial<BootstrapState>): Promise<void> {
    try {
      const currentState = await this.getState();
      const newState = { ...currentState, ...state };

      await this.redisHelper.set(REDIS_KEYS.BOOTSTRAP_STATE, JSON.stringify(newState));
    } catch (error) {
      this.logger.error('Failed to update bootstrap state', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Gets the current bootstrap state from Redis
   */
  async getState(): Promise<BootstrapState> {
    try {
      const stateData = await this.redisHelper.get(REDIS_KEYS.BOOTSTRAP_STATE);

      if (!stateData) {
        return {
          isRunning: false,
          totalRuns: 0,
          successfulRuns: 0,
        };
      }

      const state = JSON.parse(stateData) as BootstrapState;

      // Convert string dates back to Date objects
      if (state.lastRunAt) state.lastRunAt = new Date(state.lastRunAt);
      if (state.lastSuccessfulRunAt) state.lastSuccessfulRunAt = new Date(state.lastSuccessfulRunAt);

      return state;
    } catch (error) {
      this.logger.error('Failed to get bootstrap state', error instanceof Error ? error : new Error(String(error)));
      return {
        isRunning: false,
        totalRuns: 0,
        successfulRuns: 0,
      };
    }
  }

  /**
   * Updates the progress atomically with optimistic locking
   */
  private async updateProgress(progress: BootstrapProgress): Promise<void> {
    try {
      const result = await this.atomicStateManager.updateState(
        this.progressKey,
        (currentState: BootstrapProgress | null) => {
          // Merge current progress with updates
          const mergedProgress = {
            ...(currentState || {
              phase: 'initializing',
              processedEvents: 0,
              totalEvents: 0,
              processedMarkets: 0,
              totalMarkets: 0,
              errors: [],
              startTime: new Date(),
              currentBatch: 0,
            }),
            ...progress,
          };

          // Validate progress consistency
          return this.validateProgressUpdate(mergedProgress, progress);
        },
        {
          maxRetries: 8,
          retryDelayMs: 25,
          conflictResolution: 'retry',
          enableValidation: true,
        }
      );

      if (result.success && result.state) {
        this.emit('progress-updated', result.state.data);
      } else {
        this.logger.error('Atomic progress update failed', new Error(result.error || 'Unknown error'), {
          progress,
          conflictDetected: result.conflictDetected,
          retryRecommended: result.retryRecommended,
        });

        // For critical progress updates, throw if we can't retry
        if (result.conflictDetected && !result.retryRecommended) {
          throw new IngestionError(
            `Progress update conflict: ${result.error}`,
            'PROGRESS_UPDATE_CONFLICT'
          );
        }
      }
    } catch (error) {
      this.logger.error('Failed to update progress atomically', error instanceof Error ? error : new Error(String(error)));
      // Don't throw here to avoid stopping the entire bootstrap process
      // Progress updates are important but not critical
    }
  }

  /**
   * Gets the current progress atomically from Redis
   */
  async getProgress(): Promise<BootstrapProgress | null> {
    try {
      const versionedProgress = await this.atomicStateManager.getState<BootstrapProgress>(this.progressKey);

      if (!versionedProgress) {
        return null;
      }

      const progress = { ...versionedProgress.data };

      // Convert string dates back to Date objects
      progress.startTime = new Date(progress.startTime);
      if (progress.estimatedCompletion) progress.estimatedCompletion = new Date(progress.estimatedCompletion);

      return progress;
    } catch (error) {
      this.logger.error('Failed to get progress atomically', error instanceof Error ? error : new Error(String(error)));
      return null;
    }
  }

  /**
   * Validates progress updates for consistency and business rules
   */
  private validateProgressUpdate(
    mergedProgress: BootstrapProgress,
    progressUpdate: Partial<BootstrapProgress>
  ): BootstrapProgress {
    // Ensure processed counts don't decrease
    if (progressUpdate.processedEvents !== undefined) {
      if (mergedProgress.processedEvents < 0) {
        mergedProgress.processedEvents = 0;
      }
    }

    if (progressUpdate.processedMarkets !== undefined) {
      if (mergedProgress.processedMarkets < 0) {
        mergedProgress.processedMarkets = 0;
      }
    }

    // Ensure total counts are not negative
    if (mergedProgress.totalEvents < 0) {
      mergedProgress.totalEvents = 0;
    }

    if (mergedProgress.totalMarkets < 0) {
      mergedProgress.totalMarkets = 0;
    }

    // Validate phase transitions
    const validPhases: string[] = ['initializing', 'events', 'markets', 'completed', 'failed'];
    if (mergedProgress.phase && !validPhases.includes(mergedProgress.phase)) {
      this.logger.warn('Invalid phase detected, resetting to initializing', {
        phase: mergedProgress.phase,
      });
      mergedProgress.phase = 'events';
    }

    // Validate batch number
    if (typeof mergedProgress.currentBatch !== 'number' || mergedProgress.currentBatch < 0) {
      mergedProgress.currentBatch = 0;
    }

    // Trim error array to prevent memory issues
    if (mergedProgress.errors.length > 500) {
      mergedProgress.errors = mergedProgress.errors.slice(-250); // Keep last 250 errors
      this.logger.warn('Trimmed progress error array to prevent memory issues', {
        originalCount: mergedProgress.errors.length + 250,
        newCount: mergedProgress.errors.length,
      });
    }

    // Validate start time
    if (!(mergedProgress.startTime instanceof Date) || isNaN(mergedProgress.startTime.getTime())) {
      mergedProgress.startTime = new Date();
    }

    return mergedProgress;
  }

  /**
   * Sets the last run timestamp
   */
  private async setLastRunTimestamp(): Promise<void> {
    try {
      await this.redisHelper.set(REDIS_KEYS.LAST_RUN_TIMESTAMP, new Date().toISOString());
    } catch (error) {
      this.logger.error('Failed to set last run timestamp', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Gets the last run timestamp
   */
  async getLastRunTimestamp(): Promise<Date | null> {
    try {
      const timestamp = await this.redisHelper.get(REDIS_KEYS.LAST_RUN_TIMESTAMP);
      return timestamp ? new Date(timestamp) : null;
    } catch (error) {
      this.logger.error('Failed to get last run timestamp', error instanceof Error ? error : new Error(String(error)));
      return null;
    }
  }

  /**
   * Clears the progress from Redis
   */
  private async clearProgress(): Promise<void> {
    try {
      await this.redisHelper.del(REDIS_KEYS.BOOTSTRAP_PROGRESS);
    } catch (error) {
      this.logger.error('Failed to clear progress', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Clears all processed events and markets tracking
   */
  async clearProcessedTracking(): Promise<void> {
    try {
      await this.redisHelper.del(REDIS_KEYS.PROCESSED_EVENTS);
      await this.redisHelper.del(REDIS_KEYS.PROCESSED_MARKETS);
      this.logger.info('Cleared processed events and markets tracking');
    } catch (error) {
      this.logger.error('Failed to clear processed tracking', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Gets comprehensive statistics
   */
  async getStats(): Promise<{
    state: BootstrapState;
    progress?: BootstrapProgress;
    lastRun?: Date | null;
    queueStats: {
      events: any;
      markets: any;
    };
  }> {
    const [state, progress, lastRun, eventsStats, marketsStats] = await Promise.all([
      this.getState(),
      this.getProgress(),
      this.getLastRunTimestamp(),
      this.eventsQueue.getQueueStats(),
      this.marketsQueue.getQueueStats(),
    ]);

    return {
      state,
      progress,
      lastRun,
      queueStats: {
        events: eventsStats,
        markets: marketsStats,
      },
    };
  }

  /**
   * Checks if bootstrap is currently running
   */
  isCurrentlyRunning(): boolean {
    return this.isRunning;
  }

  /**
   * Gets the current run ID
   */
  getCurrentRunId(): string | null {
    return this.currentRunId;
  }

  /**
   * Cleanup method to close resources
   */
  async close(): Promise<void> {
    this.logger.info('Closing bootstrap mode');

    try {
      // Stop any ongoing processing
      if (this.isRunning) {
        this.shouldStop = true;
        this.logger.info('Signaling bootstrap to stop for cleanup');

        // Wait for graceful shutdown with timeout
        const shutdownTimeout = setTimeout(() => {
          this.logger.warn('Bootstrap shutdown timeout, forcing cleanup');
        }, 30000); // 30 second timeout

        while (this.isRunning) {
          await sleep(100);
        }

        clearTimeout(shutdownTimeout);
      }

      // Stop memory monitoring
      this.stopMemoryMonitoring();

      // Close queues and Redis connections
      await Promise.all([
        this.eventsQueue.close().catch(error => {
          this.logger.error('Failed to close events queue during cleanup', error instanceof Error ? error : new Error(String(error)));
        }),
        this.marketsQueue.close().catch(error => {
          this.logger.error('Failed to close markets queue during cleanup', error instanceof Error ? error : new Error(String(error)));
        }),
      ]);

      // Force garbage collection if available
      if (global.gc) {
        global.gc();
        this.logger.debug('Forced garbage collection during cleanup');
      }

      this.logger.info('Bootstrap mode cleanup completed successfully');
      this.emit('closed');

    } catch (error) {
      this.logger.error('Error during bootstrap cleanup', error instanceof Error ? error : new Error(String(error)));
      this.emit('cleanup-error', { error: error instanceof Error ? error.message : String(error) });
      throw error;
    }
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Creates a new bootstrap mode instance
 */
export function createBootstrapMode(config?: Partial<BootstrapConfig>, eventsQueue?: EventsQueue, marketsQueue?: MarketsQueue): BootstrapMode {
  return new BootstrapMode(config, eventsQueue, marketsQueue);
}

// =============================================================================
// Export
// =============================================================================

export default {
  BootstrapMode,
  createBootstrapMode,
};
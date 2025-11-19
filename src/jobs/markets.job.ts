/**
 * Market processing job logic with database upserts
 * Handles the core ingestion pipeline for Polymarket markets with validation, deduplication, and error handling
 */

import { Job } from 'bullmq';
import { getMarketsDatabaseService, getEventsDatabaseService, getAdvancedTransactionManager } from '../services/database';
import { createDefaultIdempotencyManager } from '../utils/idempotency';
import { retry, defaultRetryCondition } from '../utils/retry';
import { logger, createJobLogger } from '../utils/logger';
import { getSafeId, getSafeMarketId, getSafeEventId, getSafeUpsertId, getSafePolymarketId, getSafeJobId, hasValidId } from '../utils/safe-id-access';
import { ProcessMarketData, PolymarketMarket, GammaMarket, JobResult, ValidationError, IngestionError, UUIDString } from '../types';

// =============================================================================
// Job Configuration
// =============================================================================

export interface MarketsJobConfig {
  enableIdempotency?: boolean;
  idempotencyTtl?: number;
  enableRetry?: boolean;
  maxRetries?: number;
  validateMarket?: boolean;
  validateEvent?: boolean;
  skipInactiveMarkets?: boolean;
  dryRun?: boolean;
  cascadeEventUpdate?: boolean;
  // New configuration options for transaction coordination
  enableTransactionCoordination?: boolean;
  isolationLevel?: 'READ_COMMITTED' | 'REPEATABLE_READ' | 'SERIALIZABLE';
  lockTimeout?: number;
  deadlockRetries?: number;
  asyncEventUpdate?: boolean;
}

export interface MarketProcessingContext {
  jobId: string;
  attempt: number;
  startTime: number;
  config: MarketsJobConfig;
  metadata?: Record<string, any>;
}

// =============================================================================
// Market Validation
// =============================================================================

/**
 * Validates a Polymarket market before processing
 */
export function validatePolymarketMarket(market: PolymarketMarket): {
  isValid: boolean;
  errors: string[];
  warnings: string[];
} {
  const errors: string[] = [];
  const warnings: string[] = [];

  // Required fields
  if (!hasValidId(market)) {
    errors.push('Market ID is required');
  }
  if (!market.question) {
    errors.push('Market question is required');
  }
  // Check for event_id only on PolymarketMarket
  if ('event_id' in market && !market.event_id) {
    errors.push('Event ID is required');
  }
  if (!market.conditionId) {
    errors.push('Condition ID is required');
  }
  if ('slug' in market && !market.slug) {
    warnings.push('Market slug is missing');
  }

  // Optional but important fields
  if (!market.description) {
    warnings.push('Market description is missing');
  }
  if (!market.marketType) {
    warnings.push('Market type is missing');
  }

  // Outcome validation - handle JSON string format from Polymarket API
  let outcomeTitles: string[] = [];
  let outcomePrices: number[] = [];

  if (market.outcomes) {
    try {
      outcomeTitles = JSON.parse(market.outcomes);
    } catch {
      errors.push('Invalid outcomes format - must be valid JSON array');
    }
  }

  if (market.outcomePrices) {
    try {
      const prices = JSON.parse(market.outcomePrices);
      outcomePrices = prices.map((p: any) => Number(p));
    } catch {
      errors.push('Invalid outcome prices format - must be valid JSON array');
    }
  }

  if (outcomeTitles.length === 0) {
    errors.push('Outcome titles are required');
  }

  if (outcomePrices.length === 0) {
    errors.push('Outcome prices are required');
  }

  if (outcomeTitles.length !== outcomePrices.length) {
    errors.push('Outcome titles and prices count mismatch');
  }

  // Price validation
  for (let i = 0; i < outcomePrices.length; i++) {
    const price = outcomePrices[i];
    if (typeof price !== 'number' || price < 0 || price > 1) {
      errors.push(`Invalid outcome price at index ${i}: ${price}. Should be between 0 and 1`);
    }
  }

  // Date validation
  const now = new Date();
  if (market.startDate) {
    const startDate = new Date(market.startDate);
    if (isNaN(startDate.getTime())) {
      errors.push('Invalid startDate format');
    }
  }

  if (market.endDate) {
    const endDate = new Date(market.endDate);
    if (isNaN(endDate.getTime())) {
      errors.push('Invalid endDate format');
    } else if (endDate < now) {
      warnings.push('Market has already ended');
    }
  }

  // Volume and liquidity validation (convert strings to numbers)
  const volume = market.volume !== undefined ? parseFloat(market.volume) : undefined;
  const liquidity = market.liquidity !== undefined ? parseFloat(market.liquidity) : undefined;
  const fee = market.fee !== undefined ? parseFloat(market.fee) : undefined;

  if (volume !== undefined && !isNaN(volume) && volume < 0) {
    errors.push('Volume cannot be negative');
  }
  if (liquidity !== undefined && !isNaN(liquidity) && liquidity < 0) {
    errors.push('Liquidity cannot be negative');
  }

  // Fee validation
  if (fee !== undefined && !isNaN(fee) && (fee < 0 || fee > 1)) {
    errors.push('Fee must be between 0 and 1');
  }

  // Price change validation
  const priceChangeFields = [
    'oneDayPriceChange', 'oneHourPriceChange', 'oneWeekPriceChange',
    'oneMonthPriceChange', 'oneYearPriceChange'
  ];

  for (const field of priceChangeFields) {
    const value = market[field as keyof PolymarketMarket] as number;
    if (value !== undefined && (typeof value !== 'number' || Math.abs(value) > 1)) {
      warnings.push(`Price change ${field} seems unusual: ${value}`);
    }
  }

  // Boolean flags validation
  const booleanFlags = [
    'active', 'closed', 'archived', 'restricted', 'featured', 'new',
    'sent_discord', 'enable_orderbook', 'wide_format', 'clear_book_on_start',
    'manual_activation', 'neg_risk_other', 'fpmm_live', 'ready', 'funded',
    'cyom', 'approved', 'pagerduty_notification_enabled', 'ready_for_cron',
    'holding_rewards_enabled', 'rfq_enabled', 'fees_enabled'
  ];

  for (const flag of booleanFlags) {
    const value = market[flag as keyof PolymarketMarket];
    if (value !== undefined && typeof value !== 'boolean') {
      warnings.push(`Flag ${flag} should be boolean, got ${typeof value}`);
    }
  }

  return {
    isValid: errors.length === 0,
    errors,
    warnings,
  };
}

/**
 * Checks if a market should be processed based on configuration
 */
export function shouldProcessMarket(market: PolymarketMarket, config: MarketsJobConfig): boolean {
  // Skip inactive markets if configured
  if (config.skipInactiveMarkets && !market.active) {
    return false;
  }

  // Skip archived markets if they're not active
  if (market.archived && !market.active) {
    return false;
  }

  return true;
}

// =============================================================================
// Main Market Processing Function
// =============================================================================

/**
 * Core market processing logic with validation, deduplication, and database operations
 */
export async function processMarket(
  marketData: ProcessMarketData,
  context: MarketProcessingContext
): Promise<JobResult> {
  const { market, eventId } = marketData;
  const { jobId, config } = context;
  const jobLogger = createJobLogger(jobId, 'process-market');
  const marketsService = getMarketsDatabaseService();
  const eventsService = getEventsDatabaseService();
  const transactionManager = getAdvancedTransactionManager();
  const startTime = Date.now();

  jobLogger.info('Starting market processing', {
    context: {
      marketId: market.id,
      eventId,
      question: market.question,
      attempt: context.attempt,
      dryRun: config.dryRun,
    },
  });

  try {
    // 1. Validate event exists if event validation is enabled
    let databaseEventId = eventId;
    if (config.validateEvent !== false) {
      const event = await eventsService.getEventById(eventId);
      if (!event) {
        const errorMessage = `Event with ID ${eventId} not found`;
        jobLogger.error('Event validation failed', new Error(errorMessage), {
          context: {
            eventId,
            marketId: market.id,
          },
        });
        throw new ValidationError(errorMessage, 'eventId');
      }
      databaseEventId = event.id;
      jobLogger.debug('Event validation passed', {
        context: {
          eventId,
          eventTitle: event.title,
        },
      });
    }

    // 2. Validate market data
    if (config.validateMarket !== false) {
      const validation = validatePolymarketMarket(market);

      if (!validation.isValid) {
        const errorMessage = `Market validation failed: ${validation.errors.join(', ')}`;
        jobLogger.error('Market validation failed', new Error(errorMessage), {
          context: {
            marketId: market.id,
            eventId: databaseEventId,
            question: market.question,
            errors: validation.errors,
            warnings: validation.warnings,
          },
        });
        throw new ValidationError(errorMessage, 'market');
      }

      if (validation.warnings.length > 0) {
        jobLogger.warn('Market validation warnings', {
          context: {
            marketId: market.id,
            eventId: databaseEventId,
            warnings: validation.warnings,
          },
        });
      }
    }

    // 3. Check if market should be processed
    if (!shouldProcessMarket(market, config)) {
      jobLogger.info('Market skipped based on configuration', {
        context: {
          marketId: market.id,
          eventId: databaseEventId,
          active: market.active,
          archived: market.archived,
          skipInactive: config.skipInactiveMarkets,
        },
      });
      return {
        success: true,
        processed: 0,
        errors: [],
        timestamp: new Date(),
      };
    }

    // 4. Setup idempotency if enabled
    const idempotencyKey = `market-processing-${market.id}`;
    let idempotencyResult: any = null;

    if (config.enableIdempotency !== false) {
      const idempotencyManager = createDefaultIdempotencyManager({
        ttlSeconds: config.idempotencyTtl || 3600,
        keyPrefix: 'markets-job:',
      });

      idempotencyResult = await idempotencyManager.checkDuplicate(idempotencyKey);

      if (idempotencyResult.isDuplicate && idempotencyResult.record?.status === 'completed') {
        jobLogger.info('Market already processed (idempotent)', {
          context: {
            marketId: market.id,
            eventId: databaseEventId,
            processedAt: idempotencyResult.record.updatedAt,
          },
        });
        return {
          success: true,
          processed: 1,
          errors: [],
          timestamp: new Date(),
        };
      }
    }

    // 5. Process the market (with or without retry)
    const processMarketOperation = async (): Promise<any> => {
      if (config.dryRun) {
        jobLogger.info('Dry run mode - skipping database operations', {
          context: {
            marketId: market.id,
            eventId: databaseEventId,
          },
        });
        return { success: true, marketId: market.id, eventId: databaseEventId, dryRun: true };
      }

      return await marketsService.upsertMarket(market as any, databaseEventId);
    };

    const result = config.enableRetry !== false
      ? await retry(
          () => processMarketOperation(),
          {
            maxAttempts: config.maxRetries || 3,
            baseDelay: 1000,
            maxDelay: 10000,
            retryCondition: defaultRetryCondition,
            name: `process-market-${market.id}`,
          }
        )
      : await processMarketOperation();

    // 6. Handle cascade event update asynchronously to prevent deadlocks
    if (config.cascadeEventUpdate && !config.dryRun && result.success) {
      if (config.asyncEventUpdate !== false) {
        // Fire-and-forget asynchronous event update to prevent waiting on event processing
        updateEventTimestampAsync(databaseEventId, market.id, jobLogger, config).catch(error => {
          // Error is handled inside the async method
        });
      } else {
        // Synchronous update with proper transaction coordination (legacy behavior)
        try {
          const lockKeys = require('../services/database/transaction-manager').AdvancedTransactionManager.createLockKeys([databaseEventId]);

          await transactionManager.executeWithTransaction(
            [
              async () => eventsService.updateIngestionTimestamp(databaseEventId)
            ],
            lockKeys,
            {
              isolationLevel: config.isolationLevel || 'READ_COMMITTED',
              lockTimeout: config.lockTimeout || 15000, // Shorter timeout for cascade updates
              retryOnDeadlock: true,
              maxRetries: config.deadlockRetries || 2,
              backoffMultiplier: 500,
              priority: 3, // High priority for cascade updates
            }
          );

          jobLogger.debug('Updated event ingestion timestamp with transaction coordination', {
            context: {
              eventId: databaseEventId,
              marketId: market.id,
            },
          });
        } catch (updateError) {
          jobLogger.warn('Failed to update event timestamp with transaction coordination', updateError instanceof Error ? updateError : new Error(String(updateError)));
          // Don't fail the job for this, just log the warning
        }
      }
    }

    // 7. Update idempotency record if enabled
    if (config.enableIdempotency !== false && idempotencyResult?.isDuplicate !== true) {
      const idempotencyManager = createDefaultIdempotencyManager({
        ttlSeconds: config.idempotencyTtl || 3600,
        keyPrefix: 'markets-job:',
      });

      await idempotencyManager.completeRecord(idempotencyKey, result);
    }

    const processingTime = Date.now() - startTime;
    jobLogger.info('Market processing completed successfully', {
      context: {
        marketId: market.id,
        eventId: databaseEventId,
        question: market.question,
        processingTime,
        created: result.created,
        updated: result.updated,
        dryRun: config.dryRun,
      },
    });

    return {
      success: true,
      processed: 1,
      errors: [],
      timestamp: new Date(),
    };

  } catch (error) {
    const processingTime = Date.now() - startTime;
    const errorMessage = error instanceof Error ? error.message : String(error);

    jobLogger.error('Market processing failed', error instanceof Error ? error : new Error(errorMessage), {
      context: {
        marketId: market.id,
        eventId,
        question: market.question,
        processingTime,
        attempt: context.attempt,
        maxRetries: config.maxRetries,
      },
    });

    // Update idempotency record with failure if enabled
    if (config.enableIdempotency !== false) {
      try {
        const idempotencyManager = createDefaultIdempotencyManager({
          ttlSeconds: config.idempotencyTtl || 3600,
          keyPrefix: 'markets-job:',
        });
        await idempotencyManager.failRecord(`market-processing-${market.id}`, errorMessage);
      } catch (idempotencyError) {
        jobLogger.warn('Failed to update idempotency record', idempotencyError instanceof Error ? idempotencyError : new Error(String(idempotencyError)));
      }
    }

    throw error;
  }
}

// =============================================================================
// BullMQ Job Processor
// =============================================================================

/**
 * BullMQ job processor for market processing
 */
export async function marketsJobProcessor(job: Job<ProcessMarketData>): Promise<JobResult> {
  const jobData = job.data;
  const jobId = job.id || 'unknown';
  const attempt = job.attemptsMade + 1;

  // Extract configuration from job data or use defaults with new transaction coordination features
  const config: MarketsJobConfig = {
    enableIdempotency: true,
    idempotencyTtl: 3600,
    enableRetry: true,
    maxRetries: 3,
    validateMarket: true,
    validateEvent: true,
    skipInactiveMarkets: false,
    dryRun: false,
    cascadeEventUpdate: true,
    // New default configurations for transaction coordination
    enableTransactionCoordination: true,
    isolationLevel: 'READ_COMMITTED',
    lockTimeout: 30000,
    deadlockRetries: 5,
    asyncEventUpdate: true, // Enable async updates by default to prevent deadlocks
    ...((jobData as any).config || {}),
  };

  const context: MarketProcessingContext = {
    jobId,
    attempt,
    startTime: Date.now(),
    config,
    metadata: (jobData as any).metadata,
  };

  return await processMarket(jobData, context);
}

// =============================================================================
// Batch Market Processing
// =============================================================================

/**
 * Processes multiple markets in batch
 */
export async function processBatchMarkets(
  marketsData: ProcessMarketData[],
  config: MarketsJobConfig = {}
): Promise<{
  results: JobResult[];
  summary: {
    total: number;
    successful: number;
    failed: number;
    processingTime: number;
  };
}> {
  const startTime = Date.now();
  const results: JobResult[] = [];
  let successful = 0;
  let failed = 0;

  logger.info('Starting batch market processing', {
    context: {
      batchSize: marketsData.length,
      config,
    },
  });

  // Group markets by event for more efficient processing
  const marketsByEvent = new Map<string, ProcessMarketData[]>();
  marketsData.forEach(marketData => {
    const eventId = marketData.eventId;
    if (!marketsByEvent.has(eventId)) {
      marketsByEvent.set(eventId, []);
    }
    marketsByEvent.get(eventId)!.push(marketData);
  });

  logger.debug('Grouped markets by event', {
    context: {
      totalEvents: marketsByEvent.size,
      marketsPerEvent: Array.from(marketsByEvent.values()).map(m => m.length),
    },
  });

  // Process markets concurrently with limited concurrency
  const concurrency = 10;
  const chunks = [];
  for (let i = 0; i < marketsData.length; i += concurrency) {
    chunks.push(marketsData.slice(i, i + concurrency));
  }

  for (const chunk of chunks) {
    const chunkPromises = chunk.map((marketData, index) => {
      const context: MarketProcessingContext = {
        jobId: `batch-${marketsData.indexOf(marketData)}`,
        attempt: 1,
        startTime: Date.now(),
        config,
      };

      return processMarket(marketData, context)
        .then(result => {
          results.push(result);
          if (result.success) successful++;
          return { index, result, success: true };
        })
        .catch(error => {
          const errorResult: JobResult = {
            success: false,
            processed: 0,
            errors: [error instanceof Error ? error.message : String(error)],
            timestamp: new Date(),
          };
          results.push(errorResult);
          failed++;
          return { index, result: errorResult, success: false };
        });
    });

    await Promise.allSettled(chunkPromises);
  }

  const processingTime = Date.now() - startTime;
  const summary = {
    total: marketsData.length,
    successful,
    failed,
    processingTime,
  };

  logger.info('Batch market processing completed', {
    context: {
      ...summary,
      successRate: successful / marketsData.length,
      avgProcessingTime: processingTime / marketsData.length,
      eventsProcessed: marketsByEvent.size,
    },
  });

  return { results, summary };
}

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Creates a market job with proper data structure
 */
export function createMarketJobData(
  market: PolymarketMarket,
  eventId: UUIDString,
  config?: Partial<MarketsJobConfig>,
  metadata?: Record<string, any>
): ProcessMarketData & { config?: MarketsJobConfig; metadata?: Record<string, any> } {
  return {
    market,
    eventId,
    config: config ? {
      enableIdempotency: true,
      validateMarket: true,
      validateEvent: true,
      cascadeEventUpdate: true,
      ...config
    } : undefined,
    metadata,
  };
}

/**
 * Extracts market metrics for monitoring
 */
export function extractMarketMetrics(market: PolymarketMarket): {
  volume24h: number;
  liquidity: number;
  lastTradePrice?: number;
  bestBid?: number;
  bestAsk?: number;
  spread?: number;
  outcomes: number;
  active: boolean;
  resolved: boolean;
  priceChange24h?: number;
} {
  // Parse outcomes from JSON string format
  let outcomes = 0;
  try {
    const parsed = market.outcomePrices ? JSON.parse(market.outcomePrices) : [];
    outcomes = parsed.length;
  } catch {
    outcomes = 0;
  }
  const bestBid = market.bestBid;
  const bestAsk = market.bestAsk;
  const spread = bestBid && bestAsk ? bestAsk - bestBid : undefined;

  return {
    volume24h: market.volume24hr || 0,
    liquidity: market.liquidityNum || parseFloat(market.liquidity) || 0,
    lastTradePrice: market.lastTradePrice,
    bestBid,
    bestAsk,
    spread,
    outcomes,
    active: market.active || false,
    resolved: market.closed || false,
    priceChange24h: market.oneDayPriceChange,
  };
}

/**
 * Validates market pricing consistency
 */
export function validateMarketPricing(market: PolymarketMarket): {
  isValid: boolean;
  issues: string[];
} {
  const issues: string[] = [];

  // Check if outcome prices sum to approximately 1 (for binary markets)
  let outcomePrices: number[] = [];
  if (market.outcomePrices) {
    try {
      outcomePrices = JSON.parse(market.outcomePrices).map((p: any) => Number(p));
    } catch {
      issues.push('Invalid outcome prices format');
      return { isValid: false, issues };
    }
  }

  if (outcomePrices.length === 2) {
    const sum = outcomePrices.reduce((acc, price) => acc + price, 0);
    if (Math.abs(sum - 1) > 0.01) { // Allow 1% tolerance
      issues.push(`Binary market outcome prices sum to ${sum}, expected ~1.0`);
    }
  }

  // Check bid-ask spread
  if (market.bestBid && market.bestAsk) {
    const spread = market.bestAsk - market.bestBid;
    if (spread < 0) {
      issues.push('Best ask is lower than best bid');
    }
    if (spread > 0.1) { // 10% spread is quite large
      issues.push(`Large bid-ask spread: ${(spread * 100).toFixed(2)}%`);
    }
  }

  // Check for negative prices
  // Validate individual outcome prices
  outcomePrices.forEach((price, index) => {
    if (price < 0) {
      issues.push(`Negative outcome price at index ${index}: ${price}`);
    }
    if (price > 1) {
      issues.push(`Outcome price > 1 at index ${index}: ${price}`);
    }
  });

  return {
    isValid: issues.length === 0,
    issues,
  };
}

// =============================================================================
// Asynchronous Event Update Handler
// =============================================================================

/**
 * Handles asynchronous event timestamp updates to prevent cascade deadlocks
 * This function implements fire-and-forget semantics with proper error handling
 */
async function updateEventTimestampAsync(
  eventId: string,
  marketId: string,
  logger: any,
  config: MarketsJobConfig
): Promise<void> {
  const asyncLogger = logger.child({ component: 'async-event-update' });
  const eventsService = getEventsDatabaseService();
  const transactionManager = getAdvancedTransactionManager();

  try {
    // Use a delay to allow the main market transaction to complete
    await new Promise(resolve => setTimeout(resolve, 100));

    const lockKeys = require('../services/database/transaction-manager').AdvancedTransactionManager.createLockKeys([eventId]);

    await transactionManager.executeWithTransaction(
      [
        async () => eventsService.updateIngestionTimestamp(eventId)
      ],
      lockKeys,
      {
        isolationLevel: 'READ_COMMITTED',
        lockTimeout: 10000, // 10 seconds for async updates
        retryOnDeadlock: true,
        maxRetries: 5,
        backoffMultiplier: 2000,
        priority: 1, // Lower priority to not block main operations
      }
    );

    asyncLogger.debug('Async event timestamp update completed', {
      context: {
        eventId,
        marketId,
      },
    });

  } catch (error) {
    const errorMessage = error instanceof Error ? error.message : String(error);

    // Don't rethrow - this is fire-and-forget, just log the error
    asyncLogger.warn('Async event timestamp update failed', error instanceof Error ? error : new Error(errorMessage), {
      context: {
        eventId,
        marketId,
        error: errorMessage,
      },
    });

    // Optionally add to a retry queue or monitoring system
    // For now, we just log and continue to prevent cascading failures
  }
}

// =============================================================================
// Exports
// =============================================================================

export default {
  marketsJobProcessor,
  processMarket,
  processBatchMarkets,
  validatePolymarketMarket,
  shouldProcessMarket,
  createMarketJobData,
  extractMarketMetrics,
  validateMarketPricing,
  updateEventTimestampAsync,
};
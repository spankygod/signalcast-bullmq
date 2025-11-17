/**
 * Event processing job logic with database upserts
 * Handles the core ingestion pipeline for Polymarket events with validation, deduplication, and error handling
 */

import { Job } from 'bullmq';
import { getEventsDatabaseService } from '../services/database/events';
import { createDefaultIdempotencyManager } from '../utils/idempotency';
import { retry, defaultRetryCondition } from '../utils/retry';
import { logger, createJobLogger } from '../utils/logger';
import { ProcessEventData, PolymarketEvent, JobResult, ValidationError, IngestionError } from '../types';

// =============================================================================
// Job Configuration
// =============================================================================

export interface EventsJobConfig {
  enableIdempotency?: boolean;
  idempotencyTtl?: number;
  enableRetry?: boolean;
  maxRetries?: number;
  validateEvent?: boolean;
  skipInactiveEvents?: boolean;
  dryRun?: boolean;
}

export interface EventProcessingContext {
  jobId: string;
  attempt: number;
  startTime: number;
  config: EventsJobConfig;
  metadata?: Record<string, any>;
}

// =============================================================================
// Event Validation
// =============================================================================

/**
 * Validates a Polymarket event before processing
 */
export function validatePolymarketEvent(event: PolymarketEvent): {
  isValid: boolean;
  errors: string[];
  warnings: string[];
} {
  const errors: string[] = [];
  const warnings: string[] = [];

  // Required fields
  if (!event.id) {
    errors.push('Event ID is required');
  }
  if (!event.title) {
    errors.push('Event title is required');
  }
  if (!event.slug) {
    warnings.push('Event slug is missing');
  }

  // Optional but important fields
  if (!event.description) {
    warnings.push('Event description is missing');
  }
  if (!event.category) {
    warnings.push('Event category is missing');
  }
  if (!event.tags || event.tags.length === 0) {
    warnings.push('Event has no tags');
  }

  // Date validation
  const now = new Date();
  if (event.start_date) {
    const startDate = new Date(event.start_date);
    if (isNaN(startDate.getTime())) {
      errors.push('Invalid start_date format');
    }
  }

  if (event.end_date) {
    const endDate = new Date(event.end_date);
    if (isNaN(endDate.getTime())) {
      errors.push('Invalid end_date format');
    } else if (endDate < now) {
      warnings.push('Event has already ended');
    }
  }

  // Volume and liquidity validation
  if (event.volume_total !== undefined && event.volume_total < 0) {
    errors.push('Volume total cannot be negative');
  }
  if (event.liquidity !== undefined && event.liquidity < 0) {
    errors.push('Liquidity cannot be negative');
  }

  // Boolean flags validation
  const booleanFlags = [
    'active', 'closed', 'archived', 'restricted', 'new', 'featured',
    'comments_enabled', 'cyom', 'show_all_outcomes', 'show_market_images',
    'enable_neg_risk', 'neg_risk_augmented', 'pending_deployment', 'deploying'
  ];

  for (const flag of booleanFlags) {
    const value = event[flag as keyof PolymarketEvent];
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
 * Checks if an event should be processed based on configuration
 */
export function shouldProcessEvent(event: PolymarketEvent, config: EventsJobConfig): boolean {
  // Skip inactive events if configured
  if (config.skipInactiveEvents && !event.active) {
    return false;
  }

  // Skip archived events if they're not active
  if (event.archived && !event.active) {
    return false;
  }

  return true;
}

// =============================================================================
// Main Event Processing Function
// =============================================================================

/**
 * Core event processing logic with validation, deduplication, and database operations
 */
export async function processEvent(
  eventData: ProcessEventData,
  context: EventProcessingContext
): Promise<JobResult> {
  const { event } = eventData;
  const { jobId, config } = context;
  const jobLogger = createJobLogger(jobId, 'process-event');
  const eventsService = getEventsDatabaseService();
  const startTime = Date.now();

  jobLogger.info('Starting event processing', {
    context: {
      eventId: event.id,
      eventTitle: event.title,
      attempt: context.attempt,
      dryRun: config.dryRun,
    },
  });

  try {
    // 1. Validate event data
    if (config.validateEvent !== false) {
      const validation = validatePolymarketEvent(event);

      if (!validation.isValid) {
        const errorMessage = `Event validation failed: ${validation.errors.join(', ')}`;
        jobLogger.error('Event validation failed', new Error(errorMessage), {
          context: {
            eventId: event.id,
            errors: validation.errors,
            warnings: validation.warnings,
          },
        });
        throw new ValidationError(errorMessage, 'event');
      }

      if (validation.warnings.length > 0) {
        jobLogger.warn('Event validation warnings', {
          context: {
            eventId: event.id,
            warnings: validation.warnings,
          },
        });
      }
    }

    // 2. Check if event should be processed
    if (!shouldProcessEvent(event, config)) {
      jobLogger.info('Event skipped based on configuration', {
        context: {
          eventId: event.id,
          active: event.active,
          archived: event.archived,
          skipInactive: config.skipInactiveEvents,
        },
      });
      return {
        success: true,
        processed: 0,
        errors: [],
        timestamp: new Date(),
      };
    }

    // 3. Setup idempotency if enabled
    const idempotencyKey = `event-processing-${event.id}`;
    let idempotencyResult: any = null;

    if (config.enableIdempotency !== false) {
      const idempotencyManager = createDefaultIdempotencyManager({
        ttlSeconds: config.idempotencyTtl || 3600,
        keyPrefix: 'events-job:',
      });

      idempotencyResult = await idempotencyManager.checkDuplicate(idempotencyKey);

      if (idempotencyResult.isDuplicate && idempotencyResult.record?.status === 'completed') {
        jobLogger.info('Event already processed (idempotent)', {
          context: {
            eventId: event.id,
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

    // 4. Process the event (with or without retry)
    const processEventOperation = async (): Promise<any> => {
      if (config.dryRun) {
        jobLogger.info('Dry run mode - skipping database operations', {
          context: { eventId: event.id },
        });
        return { success: true, eventId: event.id, dryRun: true };
      }

      return await eventsService.upsertEvent(event);
    };

    const result = config.enableRetry !== false
      ? await retry(
          () => processEventOperation(),
          {
            maxAttempts: config.maxRetries || 3,
            baseDelay: 1000,
            maxDelay: 10000,
            retryCondition: defaultRetryCondition,
            name: `process-event-${event.id}`,
          }
        )
      : await processEventOperation();

    // 5. Update idempotency record if enabled
    if (config.enableIdempotency !== false && idempotencyResult?.isDuplicate !== true) {
      const idempotencyManager = createDefaultIdempotencyManager({
        ttlSeconds: config.idempotencyTtl || 3600,
        keyPrefix: 'events-job:',
      });

      await idempotencyManager.completeRecord(idempotencyKey, result);
    }

    const processingTime = Date.now() - startTime;
    jobLogger.info('Event processing completed successfully', {
      context: {
        eventId: event.id,
        eventTitle: event.title,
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

    jobLogger.error('Event processing failed', error instanceof Error ? error : new Error(errorMessage), {
      context: {
        eventId: event.id,
        eventTitle: event.title,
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
          keyPrefix: 'events-job:',
        });
        await idempotencyManager.failRecord(`event-processing-${event.id}`, errorMessage);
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
 * BullMQ job processor for event processing
 */
export async function eventsJobProcessor(job: Job<ProcessEventData>): Promise<JobResult> {
  const jobData = job.data;
  const jobId = job.id || 'unknown';
  const attempt = job.attemptsMade + 1;

  // Extract configuration from job data or use defaults
  const config: EventsJobConfig = {
    enableIdempotency: true,
    idempotencyTtl: 3600,
    enableRetry: true,
    maxRetries: 3,
    validateEvent: true,
    skipInactiveEvents: false,
    dryRun: false,
    ...((jobData as any).config || {}),
  };

  const context: EventProcessingContext = {
    jobId,
    attempt,
    startTime: Date.now(),
    config,
    metadata: (jobData as any).metadata,
  };

  return await processEvent(jobData, context);
}

// =============================================================================
// Batch Event Processing
// =============================================================================

/**
 * Processes multiple events in batch
 */
export async function processBatchEvents(
  eventsData: ProcessEventData[],
  config: EventsJobConfig = {}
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

  logger.info('Starting batch event processing', {
    context: {
      batchSize: eventsData.length,
      config,
    },
  });

  // Process events concurrently with limited concurrency
  const concurrency = 5;
  const chunks = [];
  for (let i = 0; i < eventsData.length; i += concurrency) {
    chunks.push(eventsData.slice(i, i + concurrency));
  }

  for (const chunk of chunks) {
    const chunkPromises = chunk.map((eventData, index) => {
      const context: EventProcessingContext = {
        jobId: `batch-${eventsData.indexOf(eventData)}`,
        attempt: 1,
        startTime: Date.now(),
        config,
      };

      return processEvent(eventData, context)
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
    total: eventsData.length,
    successful,
    failed,
    processingTime,
  };

  logger.info('Batch event processing completed', {
    context: {
      ...summary,
      successRate: successful / eventsData.length,
      avgProcessingTime: processingTime / eventsData.length,
    },
  });

  return { results, summary };
}

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Creates a job with proper data structure
 */
export function createEventJobData(
  event: PolymarketEvent,
  config?: Partial<EventsJobConfig>,
  metadata?: Record<string, any>
): ProcessEventData & { config?: EventsJobConfig; metadata?: Record<string, any> } {
  return {
    event,
    config: config ? { enableIdempotency: true, validateEvent: true, ...config } : undefined,
    metadata,
  };
}

/**
 * Extracts event metrics for monitoring
 */
export function extractEventMetrics(event: PolymarketEvent): {
  volume24h: number;
  liquidity: number;
  activeMarkets: number;
  category?: string;
  tags: string[];
} {
  return {
    volume24h: event.volume_24h || 0,
    liquidity: event.liquidity || 0,
    activeMarkets: event.markets?.filter(m => m.active).length || 0,
    category: event.category,
    tags: event.tags || [],
  };
}

// =============================================================================
// Exports
// =============================================================================

export default {
  eventsJobProcessor,
  processEvent,
  processBatchEvents,
  validatePolymarketEvent,
  shouldProcessEvent,
  createEventJobData,
  extractEventMetrics,
};
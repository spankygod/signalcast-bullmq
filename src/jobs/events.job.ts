/**
 * Event processing job logic with database upserts
 * Handles the core ingestion pipeline for Polymarket events with validation, deduplication, and error handling
 */

import { Job } from 'bullmq';
import { getEventsDatabaseService, getMarketsDatabaseService, getTagsDatabaseService } from '../services/database';
import { createDefaultIdempotencyManager } from '../utils/idempotency';
import { retry, defaultRetryCondition } from '../utils/retry';
import { logger, createJobLogger } from '../utils/logger';
import { getSafeId, getSafeEventId, getSafeMarketId, getSafeTagId, getSafeUpsertId, getSafePolymarketId, getSafeJobId, hasValidId, validateIds } from '../utils/safe-id-access';
import { ProcessEventData, PolymarketEvent, GammaEvent, JobResult, ValidationError, IngestionError, UUIDString } from '../types';
import { isSportsEvent } from '../utils/sports-filter';
import { getEnv } from '../config/env';

// Safe JSON parsing utility
function safeJsonParse(jsonString: string): any {
  try {
    return JSON.parse(jsonString);
  } catch {
    return null;
  }
}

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
  skipSportsEvents?: boolean;
  requireDbFields?: boolean;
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
// Utility Functions
// =============================================================================

// Note: Safe ID access functions are now imported from '../utils/safe-id-access'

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
  if (!hasValidId(event)) {
    errors.push('Event ID is required');
  }
  if (!event.title) {
    errors.push('Event title is required');
  }
  if (!(event as any).slug) {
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
  if (event.startDate) {
    const startDate = new Date(event.startDate);
    if (isNaN(startDate.getTime())) {
      errors.push('Invalid startDate format');
    }
  }

  if (event.endDate) {
    const endDate = new Date(event.endDate);
    if (isNaN(endDate.getTime())) {
      errors.push('Invalid endDate format');
    } else if (endDate < now) {
      warnings.push('Event has already ended');
    }
  }

  // Volume and liquidity validation
  if (event.volume !== undefined && event.volume < 0) {
    errors.push('Volume cannot be negative');
  }
  if (event.liquidity !== undefined && event.liquidity < 0) {
    errors.push('Liquidity cannot be negative');
  }

  // Boolean flags validation
  const booleanFlags = [
    'active', 'closed', 'archived', 'restricted', 'new', 'featured',
    'cyom', 'show_all_outcomes', 'show_market_images',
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

  // Skip sports events if configured (default to true)
  if (config.skipSportsEvents !== false && isSportsEvent(event)) {
    logger.debug('Skipping sports event', {
      eventId: getSafeEventId(event),
      title: event.title,
      category: event.category
    });
    return false;
  }

  // Skip events with missing required database fields
  if (config.requireDbFields !== false) {
    const requiredFields = ['id', 'title'];
    for (const field of requiredFields) {
      if (!event[field as keyof typeof event]) {
        logger.debug('Skipping event with missing required field', {
          eventId: getSafeEventId(event),
          missingField: field,
          title: event.title
        });
        return false;
      }
    }
  }

  return true;
}

// =============================================================================
// Nested Data Processing Functions
// =============================================================================

/**
 * Processes nested markets, outcomes, and tags from an event
 */
async function processNestedEventData(
  event: PolymarketEvent,
  databaseEventId: UUIDString,
  jobLogger: any
): Promise<void> {
  const marketsService = getMarketsDatabaseService();
  const tagsService = getTagsDatabaseService();
  const eventsService = getEventsDatabaseService();

  const tagIds: UUIDString[] = [];

  try {
    // Process markets if they exist
    if (event.markets && event.markets.length > 0) {
      jobLogger.info('Processing markets for event', {
        context: {
          eventId: getSafeEventId(event),
          marketsCount: event.markets?.length || 0,
        },
      });

      for (const market of event.markets) {
        try {
          // Validate market object before accessing properties
          if (!hasValidId(market)) {
            jobLogger.warn('Skipping invalid market object', {
              context: {
                eventId: getSafeEventId(event),
                marketIndex: event.markets?.indexOf(market) || -1,
                marketId: getSafeMarketId(market),
              },
            });
            continue;
          }

          // Debug: Log market details before upsert
          jobLogger.info('About to upsert market', {
            context: {
              eventId: getSafeEventId(event),
              databaseEventId,
              marketId: getSafeMarketId(market),
              question: market.question,
              hasOutcomes: !!market.outcomes,
              outcomesLength: market.outcomes ? (safeJsonParse(market.outcomes)?.length || 0) : 0,
              hasOutcomePrices: !!market.outcomePrices,
              outcomePricesLength: market.outcomePrices ? (safeJsonParse(market.outcomePrices)?.length || 0) : 0,
            },
          });

          // Upsert market
          const marketResult = await marketsService.upsertMarket(market, databaseEventId);

          jobLogger.info('Market upsert result', {
            context: {
              eventId: getSafeEventId(event),
              databaseEventId,
              marketId: getSafeMarketId(market),
              success: marketResult.success,
              marketIdReturned: marketResult.marketId,
              error: marketResult.error,
              created: marketResult.created,
              updated: marketResult.updated,
            },
          });

          if (marketResult.success && marketResult.marketId) {
            // Process outcomes for this market
            jobLogger.info('Processing outcomes for market', {
              context: {
                eventId: getSafeEventId(event),
                databaseEventId,
                marketId: marketResult.marketId,
                marketQuestion: market.question,
              },
            });

            // Outcomes processing removed - outcomes table doesn't exist in schema
            // await processMarketOutcomes(market, marketResult.marketId, outcomesService, jobLogger);

            jobLogger.info('Market processing completed', {
              context: {
                eventId: getSafeEventId(event),
                databaseEventId,
                marketId: marketResult.marketId,
              },
            });
          } else {
            jobLogger.error('Market upsert failed - outcomes will not be processed', new Error(marketResult.error || 'Unknown market upsert error'), {
              context: {
                eventId: getSafeEventId(event),
                databaseEventId,
                marketId: getSafeMarketId(market),
                question: market.question,
                upsertResult: marketResult,
              },
            });
          }
        } catch (error) {
          jobLogger.error('Failed to process market', error instanceof Error ? error : new Error(String(error)), {
            context: {
              marketId: getSafeMarketId(market),
              question: market?.question || 'unknown',
              marketIndex: event.markets?.indexOf(market) || -1,
            },
          });
        }
      }
    }

    // Process tags if they exist
    if (event.tags && event.tags.length > 0) {
      jobLogger.info('Processing tags for event', {
        context: {
          eventId: getSafeEventId(event),
          tagsCount: event.tags?.length || 0,
          sampleTag: event.tags?.[0] ? JSON.stringify(event.tags[0]) : 'undefined',
        },
      });

      for (let i = 0; i < (event.tags?.length || 0); i++) {
        const tag = event.tags?.[i];

        // Skip if tag is null or undefined
        if (!tag) {
          jobLogger.warn('Skipping null or undefined tag', {
            context: {
              eventId: getSafeEventId(event),
              tagIndex: i,
              tagsLength: event.tags?.length || 0,
            },
          });
          continue;
        }

        // Immediate validation of tag object
        if (tag === null || tag === undefined) {
          jobLogger.warn('Skipping null/undefined tag at index', {
            context: {
              eventId: getSafeEventId(event),
              tagIndex: i,
            },
          });
          continue;
        }

        // Debug: Log each tag structure
        jobLogger.debug('Processing tag at index', {
          context: {
            eventId: getSafeEventId(event),
            tagIndex: i,
            tagType: typeof tag,
            tagKeys: tag ? Object.keys(tag) : 'undefined',
            tagValue: tag ? JSON.stringify(tag) : 'undefined',
          },
        });
        try {
          // Handle both string and PolymarketTag formats
          let tagLabel: string;
          try {
            if (typeof tag === 'string') {
              tagLabel = tag;
            } else if (tag && typeof tag === 'object' && tag?.label !== undefined && tag?.label !== null) {
              tagLabel = String(tag.label);
            } else {
              jobLogger.warn('Skipping tag with no label', {
                context: {
                  eventId: getSafeEventId(event),
                  tagIndex: i,
                  tag: typeof tag === 'string' ? tag : JSON.stringify(tag),
                },
              });
              continue;
            }
          } catch (error) {
            jobLogger.warn('Failed to extract tag label', error instanceof Error ? error : new Error(String(error)), {
              context: {
                eventId: getSafeEventId(event),
                tagIndex: i,
                tag: typeof tag === 'string' ? tag : JSON.stringify(tag),
              },
            });
            continue;
          }

          if (!tagLabel || tagLabel.trim() === '') {
            jobLogger.warn('Skipping tag with empty label', {
              context: {
                eventId: getSafeEventId(event),
                tagIndex: i,
                tagLabel,
              },
            });
            continue;
          }

          // Create a PolymarketTag object with generated ID
          let tagString: string;
          let tagSlug: string | undefined;

          try {
            if (typeof tag === 'string') {
              tagString = tag;
              tagSlug = tag;
            } else if (tag && typeof tag === 'object') {
              tagString = tag?.label || tagLabel;
              tagSlug = tag?.slug || tag?.label || tagLabel;
            } else {
              // Fallback for any other edge cases
              tagString = tagLabel;
              tagSlug = tagLabel;
            }
          } catch (error) {
            jobLogger.warn('Failed to extract tag string/slug', error instanceof Error ? error : new Error(String(error)), {
              context: {
                eventId: getSafeEventId(event),
                tagIndex: i,
                tagLabel,
                tag: typeof tag === 'string' ? tag : JSON.stringify(tag),
              },
            });
            tagString = tagLabel;
            tagSlug = tagLabel;
          }

          // Generate a proper ID based on the available data
          let tagId: string;
          try {
            if (typeof tag === 'string') {
              tagId = `tag-${(tagString || 'unknown').toLowerCase().replace(/\s+/g, '-')}`;
            } else if (hasValidId(tag)) {
              tagId = getSafeId(tag);
            } else if (tagLabel) {
              tagId = `tag-${tagLabel.toLowerCase().replace(/\s+/g, '-')}`;
            } else {
              // Fallback: generate a unique ID
              tagId = `tag-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;
            }
          } catch (error) {
            jobLogger.warn('Failed to generate tag ID', error instanceof Error ? error : new Error(String(error)), {
              context: {
                eventId: getSafeEventId(event),
                tagLabel,
                tag: typeof tag === 'string' ? tag : JSON.stringify(tag),
              },
            });
            // Ultimate fallback
            tagId = `tag-fallback-${Date.now()}`;
          }

          const polymarketTag: any = {
            id: tagId,
            label: tagLabel,
            slug: (tagSlug || tagLabel).toString().toLowerCase().replace(/\s+/g, '-'),
            forceShow: false,
            updatedAt: new Date().toISOString(),
          };

          jobLogger.debug('Processing tag', {
            context: {
              eventId: getSafeEventId(event),
              tagId: getSafeId(polymarketTag),
              tagLabel: polymarketTag.label,
              originalTag: typeof tag === 'string' ? tag : JSON.stringify(tag),
            },
          });

          // Validate polymarketTag before passing to service
          if (!hasValidId(polymarketTag) || !polymarketTag.label) {
            jobLogger.error('Invalid polymarketTag object created', new Error('Missing required tag properties'), {
              context: {
                eventId: getSafeEventId(event),
                tagId: getSafeId(polymarketTag),
                tagLabel: polymarketTag.label,
                tagSlug: polymarketTag.slug,
                originalTag: typeof tag === 'string' ? tag : JSON.stringify(tag),
              },
            });
            continue;
          }

          // Upsert tag
          const tagResult = await tagsService.upsertTag(polymarketTag);

          if (tagResult.success && tagResult.tagId) {
            // Collect tag UUID for later update
            tagIds.push(tagResult.tagId);

            jobLogger.debug('Tag processed successfully', {
              context: {
                eventId: getSafeEventId(event),
                tagId: tagResult.tagId,
                tagLabel: tagLabel,
              },
            });
          } else {
            jobLogger.error('Tag upsert failed', new Error(tagResult.error || 'Unknown error'), {
              context: {
                eventId: getSafeEventId(event),
                tagId: getSafeId(polymarketTag),
                tagLabel: tagLabel,
                error: tagResult.error,
              },
            });
          }
        } catch (error) {
          jobLogger.error('Failed to process tag', error instanceof Error ? error : new Error(String(error)), {
            context: {
              tag: typeof tag === 'string' ? tag : JSON.stringify(tag),
              eventId: getSafeEventId(event),
              error: error instanceof Error ? error.message : String(error),
            },
          });
        }
      }
    }

    // Update event with collected tag IDs if any tags were processed
    if (tagIds.length > 0) {
      try {
        const { getEventTagsDatabaseService } = require('../services/database');
        const eventTagsService = getEventTagsDatabaseService();
        await eventTagsService.linkEventToTags(databaseEventId, tagIds);

        jobLogger.debug('Linked event to tags', {
          context: {
            eventId: getSafeEventId(event),
            databaseEventId,
            tagCount: tagIds.length,
          },
        });
      } catch (error) {
        jobLogger.error('Failed to link event to tags', error instanceof Error ? error : new Error(String(error)), {
          context: {
            eventId: getSafeEventId(event),
            databaseEventId,
            tagCount: tagIds.length,
          },
        });
        // Don't throw error here - event processing should continue even if tag ID update fails
      }
    }

    jobLogger.info('Nested data processing completed', {
      context: {
        eventId: getSafeEventId(event),
        marketsProcessed: event.markets?.length || 0,
        tagsProcessed: event.tags?.length || 0,
        tagIdsCollected: tagIds.length,
      },
    });

  } catch (error) {
    jobLogger.error('Failed to process nested data', error instanceof Error ? error : new Error(String(error)), {
      context: {
        eventId: getSafeEventId(event),
      },
    });
    throw error;
  }
}

// NOTE: processMarketOutcomes function removed - outcomes table doesn't exist in database schema
// The markets table now handles outcomes directly as JSON arrays (outcomes, outcome_prices fields)
// This reduces database complexity and improves performance by eliminating unnecessary joins.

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
      eventId: getSafeEventId(event),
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
            eventId: getSafeEventId(event),
            errors: validation.errors,
            warnings: validation.warnings,
          },
        });
        throw new ValidationError(errorMessage, 'event');
      }

      if (validation.warnings.length > 0) {
        jobLogger.warn('Event validation warnings', {
          context: {
            eventId: getSafeEventId(event),
            warnings: validation.warnings,
          },
        });
      }
    }

    // 2. Check if event should be processed
    if (!shouldProcessEvent(event, config)) {
      jobLogger.info('Event skipped based on configuration', {
        context: {
          eventId: getSafeEventId(event),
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

    // 3. Process the event with idempotency if enabled
    const processEventWithIdempotency = async (): Promise<any> => {
      if (config.dryRun) {
        jobLogger.info('Dry run mode - skipping database operations', {
          context: { eventId: getSafeEventId(event) },
        });
        return { success: true, eventId: getSafeEventId(event), dryRun: true };
      }

      // First, upsert the event to get the database event ID
      const eventResult = await eventsService.upsertEvent(event);

      if (!eventResult.success || !eventResult.eventId) {
        throw new Error(eventResult.error || 'Failed to upsert event');
      }

      const databaseEventId = eventResult.eventId;
      jobLogger.info('Event upserted successfully', {
        context: {
          eventId: getSafeEventId(event),
          databaseEventId,
          marketsCount: event.markets?.length || 0,
          tagsCount: event.tags?.length || 0,
        },
      });

      // Process nested markets, outcomes, and tags
      await processNestedEventData(event, databaseEventId, jobLogger);

      return eventResult;
    };

    let result: any;

    if (config.enableIdempotency !== false) {
      const idempotencyManager = createDefaultIdempotencyManager({
        ttlSeconds: config.idempotencyTtl || 3600,
        keyPrefix: 'events-job:',
      });

      const idempotencyKey = `event-processing-${getSafeEventId(event)}`;

      result = await idempotencyManager.processWithIdempotency(
        idempotencyKey,
        async () => {
          return config.enableRetry !== false
            ? await retry(
                () => processEventWithIdempotency(),
                {
                  maxAttempts: config.maxRetries || 3,
                  baseDelay: 1000,
                  maxDelay: 10000,
                  retryCondition: defaultRetryCondition,
                  name: `process-event-${getSafeEventId(event)}`,
                }
              )
            : await processEventWithIdempotency();
        },
        {
          metadata: {
            eventId: getSafeEventId(event),
            eventTitle: event.title,
            jobName: 'events-job',
          },
        }
      );
    } else {
      result = config.enableRetry !== false
        ? await retry(
            () => processEventWithIdempotency(),
            {
              maxAttempts: config.maxRetries || 3,
              baseDelay: 1000,
              maxDelay: 10000,
              retryCondition: defaultRetryCondition,
              name: `process-event-${getSafeEventId(event)}`,
            }
          )
        : await processEventWithIdempotency();
    }

    const processingTime = Date.now() - startTime;
    jobLogger.info('Event processing completed successfully', {
      context: {
        eventId: getSafeEventId(event),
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
        eventId: getSafeEventId(event),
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
        await idempotencyManager.failRecord(`event-processing-${getSafeEventId(event)}`, errorMessage);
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
  const jobId = getSafeJobId(job);
  const attempt = job.attemptsMade + 1;

  // Get environment configuration
  const env = getEnv();

  // Extract configuration from job data or use defaults and environment variables
  const config: EventsJobConfig = {
    enableIdempotency: true,
    idempotencyTtl: 3600,
    enableRetry: true,
    maxRetries: 3,
    validateEvent: true,
    skipInactiveEvents: false,
    skipSportsEvents: env.SKIP_SPORTS_EVENTS,
    requireDbFields: env.REQUIRE_DB_FIELDS,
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
    volume24h: event.volume24hr || 0,
    liquidity: event.liquidity || 0,
    activeMarkets: event.markets?.filter(m => m.active).length || 0,
    category: event.category,
    tags: (event.tags || []).map(tag => {
      if (typeof tag === 'string') {
        return tag;
      } else if (tag && typeof tag === 'object' && tag.label) {
        return String(tag.label);
      } else {
        return 'unknown-tag';
      }
    }),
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
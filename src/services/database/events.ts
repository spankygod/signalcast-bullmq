/**
 * Database operations for events table
 * Provides complete CRUD operations with proper PostgreSQL upserts, error handling, and vector support
 */

import { PostgrestError } from '@supabase/supabase-js';
import { getDatabaseConnection, DatabaseQueryResult, executeDbOperation, postgrestToDatabaseResult, asPostgrestPromise } from './connection';
import { getAdvancedTransactionManager, AdvancedTransactionManager } from './transaction-manager';
import { logger, createComponentLogger } from '../../utils/logger';
import { DatabaseEvent, PolymarketEvent, GammaEvent, PaginationParams, FilterParams, getEventSubcategory, getEventSortBy } from '../../types';
import { DatabaseError, ValidationError } from '../../types';
import {
  safeNumber,
  safeDate,
} from '../../utils/api-stability';
import { getSafeId, getSafeUpsertId, getSafePolymarketId, hasValidId, validateIds } from '../../utils/safe-id-access';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface EventQueryOptions {
  includeMarkets?: boolean;
  includeDeleted?: boolean;
  pagination?: PaginationParams;
  filters?: FilterParams;
}

export interface EventUpsertResult {
  success: boolean;
  eventId?: string;
  created: boolean;
  updated: boolean;
  error?: string;
}

export interface EventBatchResult {
  total: number;
  successful: number;
  failed: number;
  errors: Array<{ polymarketId: string; error: string }>;
}

export interface EventSearchParams {
  query?: string;
  category?: string;
  tags?: string[];
  dateRange?: {
    start: Date;
    end: Date;
  };
  volumeRange?: {
    min: number;
    max: number;
  };
  active?: boolean;
  featured?: boolean;
  limit?: number;
  offset?: number;
}

// =============================================================================
// Events Database Service
// =============================================================================

export class EventsDatabaseService {
  private db = getDatabaseConnection();
  private transactionManager = getAdvancedTransactionManager();
  private logger = createComponentLogger('events-database');

  /**
   * Upserts an event into the database (simplified version)
   * Uses simple upsert without complex transactions to avoid Supabase coercion errors
   */
  async upsertEvent(polymarketEvent: PolymarketEvent): Promise<EventUpsertResult> {
    const operation = 'simple-upsert-event';
    const polymarketId = getSafePolymarketId(polymarketEvent);

    try {
      // Convert Polymarket event to database format
      const eventData = this.convertPolymarketEventToDatabase(polymarketEvent);

      // Check if event exists first (simple query)
      const existingResult = await executeDbOperation('check-existing-event', () =>
        postgrestToDatabaseResult(
          this.db.getClient()
            .from('events')
            .select('id')
            .eq('polymarket_id', polymarketId)
            .maybeSingle()
        )
      );

      const created = !existingResult;

      // Perform the upsert
      const upsertResult = await executeDbOperation(operation, () =>
        postgrestToDatabaseResult(
          this.db.getClient()
            .from('events')
            .upsert(eventData, {
              onConflict: 'polymarket_id',
              ignoreDuplicates: false,
            })
            .select('id, polymarket_id')
            .single()
        )
      );

      this.logger.info(`Event ${created ? 'created' : 'updated'} successfully`, {
        context: {
          polymarketId,
          title: polymarketEvent.title,
          eventId: getSafeUpsertId(upsertResult),
          operation: created ? 'create' : 'update',
        },
      });

      return {
        success: true,
        eventId: getSafeUpsertId(upsertResult),
        created,
        updated: !created,
      };

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);

      this.logger.error('Failed to upsert event', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          polymarketId,
          title: polymarketEvent.title,
          operation,
        },
      });

      return {
        success: false,
        error: errorMessage,
        created: false,
        updated: false,
      };
    }
  }

  /**
   * Upserts multiple events in a batch with transaction coordination
   */
  async upsertEventsBatch(polymarketEvents: PolymarketEvent[]): Promise<EventBatchResult> {
    const operation = 'upsert-events-batch';

    if (polymarketEvents.length === 0) {
      return { total: 0, successful: 0, failed: 0, errors: [] };
    }

    this.logger.info(`Starting batch upsert of ${polymarketEvents.length} events with transaction coordination`, {
      context: {
        batchSize: polymarketEvents.length,
        operation,
      },
    });

    const results: EventUpsertResult[] = [];
    const errors: Array<{ polymarketId: string; error: string }> = [];

    // Create lock keys for all events to prevent concurrent batch operations (with validation)
    const { valid: validEvents, invalid: invalidEvents } = validateIds(polymarketEvents);

    // Add errors for invalid events upfront
    invalidEvents.forEach(event => {
      const error = {
        polymarketId: getSafeId(event, 'unknown'),
        error: !event ? 'Event is null or undefined' : 'Event.id is required'
      };
      errors.push(error);
      results.push({
        success: false,
        error: error.error,
        created: false,
        updated: false,
      });
    });

    const polymarketIds = validEvents.map(event => getSafeId(event));
    const lockKeys = AdvancedTransactionManager.createLockKeys(polymarketIds);

    try {
      // Process events in smaller concurrent batches with proper transaction coordination
      const concurrency = 10; // Process up to 10 events concurrently
      const eventOperations = validEvents.map(event =>
        async () => this.upsertEvent(event)
      );

      const batchResults = await this.transactionManager.executeConcurrently(
        eventOperations,
        lockKeys,
        concurrency,
        {
          isolationLevel: 'READ_COMMITTED',
          lockTimeout: 60000, // 60 seconds for batch operations
          retryOnDeadlock: true,
          maxRetries: 3,
          backoffMultiplier: 2000,
          priority: 2,
        }
      );

      results.push(...batchResults);

    } catch (error) {
      this.logger.error('Batch event upsert failed with transaction coordination', error instanceof Error ? error : new Error(String(error)), {
        context: {
          batchSize: polymarketEvents.length,
          lockKeys,
        },
      });

      // Fall back to individual processing with additional error handling
      for (const event of validEvents) {
        try {
          const result = await this.upsertEvent(event);
          results.push(result);

          if (!result.success) {
            errors.push({
              polymarketId: getSafeId(event),
              error: result.error || 'Unknown error',
            });
          }
        } catch (fallbackError) {
          const errorMessage = fallbackError instanceof Error ? fallbackError.message : String(fallbackError);
          results.push({
            success: false,
            error: errorMessage,
            created: false,
            updated: false,
          });
          errors.push({
            polymarketId: getSafeId(event),
            error: errorMessage,
          });
        }
      }
    }

    const successful = results.filter(r => r.success).length;
    const failed = results.filter(r => !r.success).length;

    this.logger.info(`Batch upsert completed with transaction coordination`, {
      context: {
        total: polymarketEvents.length,
        successful,
        failed,
        errorRate: failed / polymarketEvents.length,
        operation,
        lockKeys,
      },
    });

    return {
      total: polymarketEvents.length,
      successful,
      failed,
      errors,
    };
  }

  /**
   * Gets an event by database ID
   */
  async getEventById(eventId: string, options: EventQueryOptions = {}): Promise<DatabaseEvent | null> {
    const operation = 'get-event-by-id';

    try {
      let query = this.db.getClient().from('events').select('*').eq('id', eventId) as any;

      if (options.includeMarkets) {
        query = query.select(`
          *,
          markets(*)
        `);
      }

      const result = await executeDbOperation(operation, () => postgrestToDatabaseResult(query.single()));

      return result;

    } catch (error) {
      if (error instanceof DatabaseError && error.message.includes('No rows returned')) {
        return null;
      }

      this.logger.error('Failed to get event by ID', error instanceof Error ? error : new Error(String(error)), {
        context: {
          eventId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets an event by Polymarket ID
   */
  async getEventByPolymarketId(polymarketId: string, options: EventQueryOptions = {}): Promise<DatabaseEvent | null> {
    const operation = 'get-event-by-polymarket-id';

    try {
      let query = this.db.getClient().from('events').select('*').eq('polymarket_id', polymarketId);

      if (options.includeMarkets) {
        query = query.select(`
          *,
          markets(*)
        `);
      }

      const result = await executeDbOperation(operation, () => postgrestToDatabaseResult(query.single()));

      return result;

    } catch (error) {
      if (error instanceof DatabaseError && error.message.includes('No rows returned')) {
        return null;
      }

      this.logger.error('Failed to get event by Polymarket ID', error instanceof Error ? error : new Error(String(error)), {
        context: {
          polymarketId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Lists events with optional filtering and pagination
   */
  async listEvents(options: EventQueryOptions = {}): Promise<{ events: DatabaseEvent[]; total: number }> {
    const operation = 'list-events';

    try {
      let query = this.db.getClient().from('events').select('*', { count: 'exact' });

      // Apply filters
      if (options.filters) {
        const { filters } = options;

        if (filters.category) {
          query = query.eq('category', filters.category);
        }

        if (filters.active !== undefined) {
          query = query.eq('active', filters.active);
        }

        if (filters.closed !== undefined) {
          query = query.eq('closed', filters.closed);
        }

        if (filters.featured !== undefined) {
          query = query.eq('featured', filters.featured);
        }

        // NOTE: Tags filtering removed - events table has no 'tags' field
        // Tags are now handled through the event_tags join table
        // if (filters.tags && filters.tags.length > 0) {
        //   query = query.contains('tags', filters.tags);
        // }

        if (filters.dateRange) {
          query = query
            .gte('start_date', filters.dateRange.start.toISOString())
            .lte('end_date', filters.dateRange.end.toISOString());
        }
      }

      // Apply pagination
      if (options.pagination) {
        const { pagination } = options;

        if (pagination.limit > 0) {
          query = query.limit(pagination.limit);
        }

        if (pagination.offset > 0) {
          query = (query as any).range(pagination.offset, pagination.offset + (pagination.limit || 1000) - 1);
        }

        // Apply sorting
        if (pagination.sortBy) {
          const order = pagination.sortOrder || 'desc';
          query = query.order(pagination.sortBy, { ascending: order === 'asc' });
        } else {
          // Default sorting by updated_at desc
          query = query.order('updated_at', { ascending: false });
        }
      } else {
        // Default sorting
        query = query.order('updated_at', { ascending: false });
      }

      // Include markets if requested
      if (options.includeMarkets) {
        query = query.select(`
          *,
          markets(*)
        `);
      }

      const result = await executeDbOperation(operation, () => postgrestToDatabaseResult(query));

      return {
        events: result.data || [],
        total: result.count || 0,
      };

    } catch (error) {
      this.logger.error('Failed to list events', error instanceof Error ? error : new Error(String(error)), {
        context: {
          operation,
          options,
        },
      });

      throw error;
    }
  }

  /**
   * Searches events based on various criteria
   */
  async searchEvents(params: EventSearchParams): Promise<{ events: DatabaseEvent[]; total: number }> {
    const operation = 'search-events';

    try {
      let query = this.db.getClient().from('events').select('*', { count: 'exact' });

      // Text search in title, slug, and ticker
      if (params.query) {
        query = query.or(`
          title.ilike.%${params.query}%,
          slug.ilike.%${params.query}%,
          ticker.ilike.%${params.query}%
        `);
      }

      // Category filter
      if (params.category) {
        query = query.eq('category', params.category);
      }

      // NOTE: Tags filtering removed - events table has no 'tags' field
      // Tags are now handled through the event_tags join table
      // if (params.tags && params.tags.length > 0) {
      //   query = query.contains('tags', params.tags);
      // }

      // Date range filter
      if (params.dateRange) {
        query = query
          .gte('start_date', params.dateRange.start.toISOString())
          .lte('end_date', params.dateRange.end.toISOString());
      }

      // Volume range filter
      if (params.volumeRange) {
        query = query
          .gte('volume_24h', params.volumeRange.min)
          .lte('volume_24h', params.volumeRange.max);
      }

      // Boolean filters
      if (params.active !== undefined) {
        query = query.eq('active', params.active);
      }

      if (params.featured !== undefined) {
        query = query.eq('featured', params.featured);
      }

      // Pagination
      if (params.limit) {
        query = query.limit(params.limit);
      }

      if (params.offset) {
        query = (query as any).range(params.offset, params.offset + (params.limit || 1000) - 1);
      }

      // Default sorting by volume and activity
      query = query.order('active', { ascending: false })
                   .order('volume_24h', { ascending: false })
                   .order('updated_at', { ascending: false });

      const result = await executeDbOperation(operation, () => postgrestToDatabaseResult(query));

      return {
        events: result.data || [],
        total: result.count || 0,
      };

    } catch (error) {
      this.logger.error('Failed to search events', error instanceof Error ? error : new Error(String(error)), {
        context: {
          operation,
          params,
        },
      });

      throw error;
    }
  }

  /**
   * Updates the updated_at timestamp for an event
   */
  async updateTimestamp(eventId: string): Promise<void> {
    const operation = 'update-timestamp';

    try {
      await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('events')
            .update({ updated_at: new Date().toISOString() })
            .eq('id', eventId)
        )
      );

    } catch (error) {
      this.logger.error('Failed to update timestamp', error instanceof Error ? error : new Error(String(error)), {
        context: {
          eventId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Updates the last_ingested_at timestamp for an event (alias for updateTimestamp)
   */
  async updateIngestionTimestamp(eventId: string): Promise<void> {
    return this.updateTimestamp(eventId);
  }

  /**
   * Deletes an event (soft delete by archiving)
   */
  async deleteEvent(eventId: string): Promise<void> {
    const operation = 'delete-event';

    try {
      await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('events')
            .update({ archived: true })
            .eq('id', eventId)
        )
      );

      this.logger.info('Event deleted (archived)', {
        context: {
          eventId,
          operation,
        },
      });

    } catch (error) {
      this.logger.error('Failed to delete event', error instanceof Error ? error : new Error(String(error)), {
        context: {
          eventId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets events by category
   */
  async getEventsByCategory(category: string, limit: number = 100): Promise<DatabaseEvent[]> {
    const operation = 'get-events-by-category';

    try {
      const result = await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('events')
            .select('*')
            .eq('category', category)
            .eq('active', true)
            .order('volume_24h', { ascending: false })
            .limit(limit)
        )
      );

      return result || [];

    } catch (error) {
      this.logger.error('Failed to get events by category', error instanceof Error ? error : new Error(String(error)), {
        context: {
          category,
          limit,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets events that need to be updated based on updated_at
   */
  async getStaleEvents(hoursAgo: number = 24, limit: number = 100): Promise<DatabaseEvent[]> {
    const operation = 'get-stale-events';

    try {
      const cutoffTime = new Date(Date.now() - hoursAgo * 60 * 60 * 1000);

      const result = await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('events')
            .select('*')
            .eq('active', true)
            .lt('updated_at', cutoffTime.toISOString())
            .order('updated_at', { ascending: true })
            .limit(limit)
        )
      );

      return result || [];

    } catch (error) {
      this.logger.error('Failed to get stale events', error instanceof Error ? error : new Error(String(error)), {
        context: {
          hoursAgo,
          limit,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets event statistics
   */
  async getEventStats(): Promise<{
    totalEvents: number;
    activeEvents: number;
    eventsInLast24h: number;
    avgUpdateTime: Date;
  }> {
    const operation = 'get-event-stats';

    try {
      const twentyFourHoursAgo = new Date(Date.now() - 24 * 60 * 60 * 1000);

      const [totalResult, activeResult, recentResult] = await Promise.all([
        executeDbOperation('count-total-events', () =>
          asPostgrestPromise(
            this.db.getClient().from('events').select('*', { count: 'exact', head: true })
          )
        ),
        executeDbOperation('count-active-events', () =>
          asPostgrestPromise(
            this.db.getClient().from('events').select('*', { count: 'exact', head: true }).eq('active', true)
          )
        ),
        executeDbOperation('count-recent-events', () =>
          asPostgrestPromise(
            this.db.getClient()
              .from('events')
              .select('*', { count: 'exact', head: true })
              .gte('updated_at', twentyFourHoursAgo.toISOString())
          )
        ),
      ]);

      // Get average update time
      const avgTimeResult = await executeDbOperation('get-avg-update-time', () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('events')
            .select('updated_at')
            .order('updated_at', { ascending: false })
            .limit(1)
            .single()
        )
      );

      return {
        totalEvents: totalResult.count || 0,
        activeEvents: activeResult.count || 0,
        eventsInLast24h: recentResult.count || 0,
        avgUpdateTime: avgTimeResult?.updated_at || new Date(),
      };

    } catch (error) {
      this.logger.error('Failed to get event stats', error instanceof Error ? error : new Error(String(error)), {
        context: {
          operation,
        },
      });

      throw error;
    }
  }

  // NOTE: Tag linking is now handled by the EventTagsDatabaseService using the event_tags join table
  // The old array-based approach (tag_ids) has been removed to match the new schema

  /**
   * Converts a PolymarketEvent to the database format (clean schema)
   * Handles the actual Polymarket API JSON structure (camelCase)
   */
  private convertPolymarketEventToDatabase(event: PolymarketEvent): Partial<DatabaseEvent> {
    const now = new Date();

    const eventData: Partial<DatabaseEvent> = {
      // Required fields
      polymarket_id: getSafeId(event),
      title: event.title,

      // Identity fields
      ticker: event.ticker || null,
      slug: event.slug || null,
      description: event.description || null,
      resolution_source: event.resolutionSource || null,

      // Dates - Convert ISO strings to Date objects
      start_date: safeDate(event.startDate),
      creation_date: safeDate(event.creationDate),
      end_date: safeDate(event.endDate),
      published_at: safeDate(event.published_at),
      closed_time: safeDate(event.closedTime),

      // Media
      image: event.image || null,
      icon: event.icon || null,

      // Flags
      active: event.active,
      closed: event.closed,
      archived: event.archived,
      is_new: event.new,
      featured: event.featured,
      restricted: event.restricted,

      // Numbers
      competitive: event.competitive || 0,
      comment_count: event.commentCount || 0,

      // Additional boolean flags from schema
      cyom: event.cyom || false,
      show_all_outcomes: event.showAllOutcomes || false,
      show_market_images: event.showMarketImages !== false, // Default true per schema
      enable_neg_risk: event.enableNegRisk || false,
      neg_risk_augmented: event.negRiskAugmented || false,
      pending_deployment: event.pendingDeployment || false,
      deploying: event.deploying || false,

      // Volume Metrics
      liquidity: safeNumber(event.liquidity, 0),
      volume: safeNumber(event.volume, 0),
      open_interest: safeNumber(event.openInterest, 0),
      volume_24h: safeNumber(event.volume24hr, 0),
      volume_1w: safeNumber(event.volume1wk, 0),
      volume_1m: safeNumber(event.volume1mo, 0),
      volume_1y: safeNumber(event.volume1yr, 0),
      liquidity_amm: safeNumber(event.liquidityAmm, 0),
      liquidity_clob: safeNumber(event.liquidityClob, 0),

      // Classification
      category: event.category || null,
      subcategory: getEventSubcategory(event) || null,
      sort_by: getEventSortBy(event) || null,

      // NOTE: Tags are now handled by the event_tags join table, not arrays in the events table

      // Source API timestamps (audit trail from Polymarket)
      source_created_at: safeDate(event.createdAt),
      source_updated_at: safeDate(event.updatedAt),

      // Database timestamps
      created_at: now,
      updated_at: now,
    };

    return eventData;
  }
}

// =============================================================================
// Global Service Instance
// =============================================================================

let _eventsService: EventsDatabaseService | null = null;

/**
 * Gets the global events database service instance
 */
export function getEventsDatabaseService(): EventsDatabaseService {
  if (_eventsService === null) {
    _eventsService = new EventsDatabaseService();
  }
  return _eventsService;
}

// =============================================================================
// Export
// =============================================================================

export default {
  EventsDatabaseService,
  getEventsDatabaseService,
};
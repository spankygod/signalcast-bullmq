/**
 * Database operations for events table
 * Provides complete CRUD operations with proper PostgreSQL upserts, error handling, and vector support
 */

import { PostgrestError } from '@supabase/supabase-js';
import { getDatabaseConnection, DatabaseQueryResult, executeDbOperation } from './connection';
import { getAdvancedTransactionManager, AdvancedTransactionManager } from './transaction-manager';
import { logger, createComponentLogger } from '../../utils/logger';
import { DatabaseEvent, PolymarketEvent, PaginationParams, FilterParams } from '../../types';
import { DatabaseError, ValidationError } from '../../types';
import {
  safeNumber,
  safeString,
  safeDate,
  safeArray,
  safeBoolean,
  transformApiResponse,
  validateField,
  logApiStabilityWarning,
  processBatch,
} from '../../utils/api-stability';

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
   * Upserts an event into the database (create or update)
   * Uses transaction coordination with deadlock detection and retry logic
   */
  async upsertEvent(polymarketEvent: PolymarketEvent): Promise<EventUpsertResult> {
    const operation = 'upsert-event';
    const polymarketId = polymarketEvent.id;

    try {
      // Create lock key for this event to prevent concurrent upserts
      const lockKeys = AdvancedTransactionManager.createLockKeys([polymarketId]);

      // Convert Polymarket event to database format
      const eventData = this.convertPolymarketEventToDatabase(polymarketEvent);

      // Execute within managed transaction with proper locking
      const result = await this.transactionManager.executeWithTransaction(
        [
          // Check if event exists first
          async () => {
            const existingResult = await executeDbOperation('check-existing-event', () =>
              this.db.getClient()
                .from('events')
                .select('id')
                .eq('polymarket_id', polymarketId)
                .single()
            );
            return existingResult;
          },
          // Perform the upsert
          async () => {
            return await executeDbOperation(operation, () =>
              this.db.getClient()
                .from('events')
                .upsert(eventData, {
                  onConflict: 'polymarket_id',
                  ignoreDuplicates: false,
                })
                .select('id')
                .single()
            );
          },
        ],
        lockKeys,
        {
          isolationLevel: 'READ_COMMITTED',
          lockTimeout: 30000, // 30 seconds
          retryOnDeadlock: true,
          maxRetries: 5,
          backoffMultiplier: 1000,
          priority: 1,
        }
      );

      // The result from the first operation (existence check)
      const existingEvent = result[0];
      const created = existingEvent === null;
      const upsertResult = result[1];

      this.logger.info(`Event ${created ? 'created' : 'updated'} with transaction coordination`, {
        context: {
          polymarketId,
          title: polymarketEvent.title,
          eventId: upsertResult.id,
          operation: created ? 'create' : 'update',
          lockKeys,
        },
      });

      return {
        success: true,
        eventId: upsertResult.id,
        created,
        updated: !created,
      };

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);
      const isDeadlock = this.transactionManager['deadlockDetector'].isDeadlockError(error);

      this.logger.error('Failed to upsert event with transaction coordination', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          polymarketId,
          title: polymarketEvent.title,
          isDeadlock: isDeadlock.detected,
          deadlockDetails: isDeadlock.errorDetails,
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

    // Create lock keys for all events to prevent concurrent batch operations
    const polymarketIds = polymarketEvents.map(event => event.id);
    const lockKeys = AdvancedTransactionManager.createLockKeys(polymarketIds);

    const results: EventUpsertResult[] = [];
    const errors: Array<{ polymarketId: string; error: string }> = [];

    try {
      // Process events in smaller concurrent batches with proper transaction coordination
      const concurrency = 10; // Process up to 10 events concurrently
      const eventOperations = polymarketEvents.map(event =>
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
      for (const event of polymarketEvents) {
        try {
          const result = await this.upsertEvent(event);
          results.push(result);

          if (!result.success) {
            errors.push({
              polymarketId: event.id,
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
            polymarketId: event.id,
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
      let query = this.db.getClient().from('events').select('*').eq('id', eventId);

      if (options.includeMarkets) {
        query = query.select(`
          *,
          markets(*)
        `);
      }

      const result = await executeDbOperation(operation, () => query.single());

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

      const result = await executeDbOperation(operation, () => query.single());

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

        if (filters.tags && filters.tags.length > 0) {
          query = query.contains('tags', filters.tags);
        }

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
          query = query.offset(pagination.offset);
        }

        // Apply sorting
        if (pagination.sortBy) {
          const order = pagination.sortOrder || 'desc';
          query = query.order(pagination.sortBy, { ascending: order === 'asc' });
        } else {
          // Default sorting by last_ingested_at desc
          query = query.order('last_ingested_at', { ascending: false });
        }
      } else {
        // Default sorting
        query = query.order('last_ingested_at', { ascending: false });
      }

      // Include markets if requested
      if (options.includeMarkets) {
        query = query.select(`
          *,
          markets(*)
        `);
      }

      const result = await executeDbOperation(operation, () => query);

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

      // Tags filter
      if (params.tags && params.tags.length > 0) {
        query = query.contains('tags', params.tags);
      }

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
        query = query.offset(params.offset);
      }

      // Default sorting by volume and activity
      query = query.order('active', { ascending: false })
                   .order('volume_24h', { ascending: false })
                   .order('last_ingested_at', { ascending: false });

      const result = await executeDbOperation(operation, () => query);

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
   * Updates the last_ingested_at timestamp for an event
   */
  async updateIngestionTimestamp(eventId: string): Promise<void> {
    const operation = 'update-ingestion-timestamp';

    try {
      await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('events')
          .update({ last_ingested_at: new Date().toISOString() })
          .eq('id', eventId)
      );

    } catch (error) {
      this.logger.error('Failed to update ingestion timestamp', error instanceof Error ? error : new Error(String(error)), {
        context: {
          eventId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Deletes an event (soft delete by archiving)
   */
  async deleteEvent(eventId: string): Promise<void> {
    const operation = 'delete-event';

    try {
      await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('events')
          .update({ archived: true })
          .eq('id', eventId)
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
        this.db.getClient()
          .from('events')
          .select('*')
          .eq('category', category)
          .eq('active', true)
          .order('volume_24h', { ascending: false })
          .limit(limit)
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
   * Gets events that need to be updated based on last_ingested_at
   */
  async getStaleEvents(hoursAgo: number = 24, limit: number = 100): Promise<DatabaseEvent[]> {
    const operation = 'get-stale-events';

    try {
      const cutoffTime = new Date(Date.now() - hoursAgo * 60 * 60 * 1000);

      const result = await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('events')
          .select('*')
          .eq('active', true)
          .lt('last_ingested_at', cutoffTime.toISOString())
          .order('last_ingested_at', { ascending: true })
          .limit(limit)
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
   * Gets ingestion statistics
   */
  async getIngestionStats(): Promise<{
    totalEvents: number;
    activeEvents: number;
    eventsInLast24h: number;
    avgIngestionTime: Date;
  }> {
    const operation = 'get-ingestion-stats';

    try {
      const twentyFourHoursAgo = new Date(Date.now() - 24 * 60 * 60 * 1000);

      const [totalResult, activeResult, recentResult] = await Promise.all([
        executeDbOperation('count-total-events', () =>
          this.db.getClient().from('events').select('*', { count: 'exact', head: true })
        ),
        executeDbOperation('count-active-events', () =>
          this.db.getClient().from('events').select('*', { count: 'exact', head: true }).eq('active', true)
        ),
        executeDbOperation('count-recent-events', () =>
          this.db.getClient()
            .from('events')
            .select('*', { count: 'exact', head: true })
            .gte('last_ingested_at', twentyFourHoursAgo.toISOString())
        ),
      ]);

      // Get average ingestion time
      const avgTimeResult = await executeDbOperation('get-avg-ingestion-time', () =>
        this.db.getClient()
          .from('events')
          .select('last_ingested_at')
          .order('last_ingested_at', { ascending: false })
          .limit(1)
          .single()
      );

      return {
        totalEvents: totalResult.count || 0,
        activeEvents: activeResult.count || 0,
        eventsInLast24h: recentResult.count || 0,
        avgIngestionTime: avgTimeResult?.last_ingested_at || new Date(),
      };

    } catch (error) {
      this.logger.error('Failed to get ingestion stats', error instanceof Error ? error : new Error(String(error)), {
        context: {
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Converts a PolymarketEvent to the complete database format (69 fields)
   * Handles NULL values properly for Polymarket API instability
   */
  private convertPolymarketEventToDatabase(event: PolymarketEvent): Partial<DatabaseEvent> {
    const now = new Date().toISOString();
    const stabilityWarnings: Array<{ field: string; value: any; expectedType: string; reason: string }> = [];

    // Comprehensive field mappings for all 69 fields
    const mappings = [
      // Identity (7 fields)
      { apiField: 'id', dbField: 'polymarket_id' as keyof DatabaseEvent, required: true },
      { apiField: 'ticker', dbField: 'ticker' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'slug', dbField: 'slug' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'title', dbField: 'title' as keyof DatabaseEvent, required: true },
      { apiField: 'description', dbField: 'description' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'resolution_source', dbField: 'resolution_source' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'subtitle', dbField: 'subtitle' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'url', dbField: 'url' as keyof DatabaseEvent, defaultValue: null },

      // Dates (8 fields) - All TIMESTAMPTZ
      { apiField: 'start_date', dbField: 'start_date' as keyof DatabaseEvent, transform: safeDate },
      { apiField: 'creation_date', dbField: 'creation_date' as keyof DatabaseEvent, transform: safeDate },
      { apiField: 'end_date', dbField: 'end_date' as keyof DatabaseEvent, transform: safeDate },
      { apiField: 'published_at', dbField: 'published_at' as keyof DatabaseEvent, transform: safeDate },
      { apiField: 'created_at', dbField: 'created_at_raw' as keyof DatabaseEvent, transform: safeDate },
      { apiField: 'updated_at', dbField: 'updated_at_raw' as keyof DatabaseEvent, transform: safeDate },
      { apiField: 'closed_time', dbField: 'closed_time' as keyof DatabaseEvent, transform: safeDate },
      { apiField: 'resolve_time', dbField: 'resolve_time' as keyof DatabaseEvent, defaultValue: null },

      // Media (5 fields)
      { apiField: 'image', dbField: 'image' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'icon', dbField: 'icon' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'banner_image', dbField: 'banner_image' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'card_image', dbField: 'card_image' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'featured_image', dbField: 'featured_image' as keyof DatabaseEvent, defaultValue: null },

      // Classification (3 fields)
      { apiField: 'category', dbField: 'category' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'subcategory', dbField: 'subcategory' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'sport', dbField: 'sport' as keyof DatabaseEvent, defaultValue: null },

      // Flags (25 fields) - All BOOLEAN with defaults
      { apiField: 'active', dbField: 'active' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'closed', dbField: 'closed' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'archived', dbField: 'archived' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'restricted', dbField: 'restricted' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'new', dbField: 'new' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'featured', dbField: 'featured' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'comments_enabled', dbField: 'comments_enabled' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'cyom', dbField: 'cyom' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'show_all_outcomes', dbField: 'show_all_outcomes' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'show_market_images', dbField: 'show_market_images' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'enable_neg_risk', dbField: 'enable_neg_risk' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'neg_risk_augmented', dbField: 'neg_risk_augmented' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'pending_deployment', dbField: 'pending_deployment' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'deploying', dbField: 'deploying' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'resolves_relatively', dbField: 'resolves_relatively' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'is_pending_report', dbField: 'is_pending_report' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'voided', dbField: 'voided' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'fpp_selected', dbField: 'fpp_selected' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'archived_unverified', dbField: 'archived_unverified' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'needs_rollback', dbField: 'needs_rollback' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'in_phase_2', dbField: 'in_phase_2' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'enable_sabo_bet', dbField: 'enable_sabo_bet' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'has_automation', dbField: 'has_automation' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'automation_run_once', dbField: 'automation_run_once' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },
      { apiField: 'manual_resolution', dbField: 'manual_resolution' as keyof DatabaseEvent, transform: (v) => safeBoolean(v, false) },

      // Volume Metrics (12 fields) - All NUMERIC with 0 defaults
      { apiField: 'liquidity', dbField: 'liquidity' as keyof DatabaseEvent, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_total', dbField: 'volume_total' as keyof DatabaseEvent, transform: (v) => safeNumber(v, 0) },
      { apiField: 'open_interest', dbField: 'open_interest' as keyof DatabaseEvent, transform: (v) => safeNumber(v, 0) },
      { apiField: 'competitive', dbField: 'competitive' as keyof DatabaseEvent, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_24h', dbField: 'volume_24h' as keyof DatabaseEvent, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_1wk', dbField: 'volume_1wk' as keyof DatabaseEvent, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_1mo', dbField: 'volume_1mo' as keyof DatabaseEvent, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_1yr', dbField: 'volume_1yr' as keyof DatabaseEvent, transform: (v) => safeNumber(v, 0) },
      { apiField: 'liquidity_amm', dbField: 'liquidity_amm' as keyof DatabaseEvent, transform: (v) => safeNumber(v, 0) },
      { apiField: 'liquidity_clob', dbField: 'liquidity_clob' as keyof DatabaseEvent, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_24h_amm', dbField: 'volume_24h_amm' as keyof DatabaseEvent, defaultValue: 0 },
      { apiField: 'volume_24h_clob', dbField: 'volume_24h_clob' as keyof DatabaseEvent, defaultValue: 0 },

      // Other Numbers (3 fields)
      { apiField: 'comment_count', dbField: 'comment_count' as keyof DatabaseEvent, transform: (v) => safeNumber(v, 0) },
      { apiField: 'share_volume', dbField: 'share_volume' as keyof DatabaseEvent, defaultValue: 0 },
      { apiField: 'total_shares', dbField: 'total_shares' as keyof DatabaseEvent, defaultValue: 0 },

      // Arrays (3 fields) - All TEXT[]
      { apiField: 'tags', dbField: 'tags' as keyof DatabaseEvent, transform: (v) => safeArray(v, []) },
      { apiField: 'outcomes', dbField: 'outcomes' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'outcome_prices', dbField: 'outcome_prices' as keyof DatabaseEvent, defaultValue: null },

      // Other Fields (3 fields)
      { apiField: 'sort_by', dbField: 'sort_by' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'question_id', dbField: 'question_id' as keyof DatabaseEvent, defaultValue: null },
      { apiField: 'rules', dbField: 'rules' as keyof DatabaseEvent, defaultValue: null },
    ];

    // Transform the API response using mappings
    const transformedData = transformApiResponse<DatabaseEvent>(event, mappings);

    // Add metadata
    const finalData = {
      ...transformedData,
      last_ingested_at: now,
      ingestion_version: 1,
    };

    // Log stability warnings if any occurred during transformation
    if (stabilityWarnings.length > 0) {
      logApiStabilityWarning('event-conversion', stabilityWarnings);
    }

    return finalData;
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
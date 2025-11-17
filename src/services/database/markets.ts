/**
 * Database operations for markets table
 * Provides complete CRUD operations with proper PostgreSQL upserts, error handling, and vector support
 */

import { PostgrestError } from '@supabase/supabase-js';
import { getDatabaseConnection, DatabaseQueryResult, executeDbOperation } from './connection';
import { getAdvancedTransactionManager, AdvancedTransactionManager } from './transaction-manager';
import { getEventsDatabaseService } from './events';
import { logger, createComponentLogger } from '../../utils/logger';
import { DatabaseMarket, PolymarketMarket, UUIDString, PaginationParams, FilterParams } from '../../types';
import { DatabaseError, ValidationError, IngestionError } from '../../types';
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

export interface MarketQueryOptions {
  includeEvent?: boolean;
  includeDeleted?: boolean;
  pagination?: PaginationParams;
  filters?: FilterParams;
}

export interface MarketUpsertResult {
  success: boolean;
  marketId?: string;
  eventId?: string;
  created: boolean;
  updated: boolean;
  error?: string;
}

export interface MarketBatchResult {
  total: number;
  successful: number;
  failed: number;
  errors: Array<{ polymarketId: string; error: string }>;
}

export interface MarketSearchParams {
  query?: string;
  eventId?: string;
  conditionId?: string;
  marketType?: string;
  dateRange?: {
    start: Date;
    end: Date;
  };
  volumeRange?: {
    min: number;
    max: number;
  };
  priceRange?: {
    min: number;
    max: number;
  };
  active?: boolean;
  resolved?: boolean;
  featured?: boolean;
  limit?: number;
  offset?: number;
}

export interface MarketPriceHistory {
  tokenId: string;
  timestamp: Date;
  price: number;
}

export interface MarketAnalytics {
  totalMarkets: number;
  activeMarkets: number;
  resolvedMarkets: number;
  totalVolume: number;
  avgPriceChange24h: number;
  marketsByType: Record<string, number>;
}

// =============================================================================
// Markets Database Service
// =============================================================================

export class MarketsDatabaseService {
  private db = getDatabaseConnection();
  private transactionManager = getAdvancedTransactionManager();
  private eventsService = getEventsDatabaseService();
  private logger = createComponentLogger('markets-database');

  /**
   * Upserts a market into the database (create or update)
   * Uses transaction coordination with deadlock detection and proper lock ordering
   */
  async upsertMarket(polymarketMarket: PolymarketMarket, eventId: UUIDString): Promise<MarketUpsertResult> {
    const operation = 'upsert-market';
    const polymarketId = polymarketMarket.id;

    try {
      // Create lock keys for both event and market to ensure proper ordering
      // Event lock first, then market lock to prevent deadlock
      const lockKeys = AdvancedTransactionManager.createLockKeys([eventId], [polymarketId]);

      // Convert Polymarket market to database format
      const marketData = this.convertPolymarketMarketToDatabase(polymarketMarket, eventId);

      // Execute within managed transaction with proper locking
      const result = await this.transactionManager.executeWithTransaction(
        [
          // Validate that the event exists
          async () => {
            const event = await this.eventsService.getEventById(eventId);
            if (!event) {
              throw new ValidationError(`Event with ID ${eventId} not found`, 'eventId');
            }
            return event;
          },
          // Check if market exists
          async () => {
            const existingResult = await executeDbOperation('check-existing-market', () =>
              this.db.getClient()
                .from('markets')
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
                .from('markets')
                .upsert(marketData, {
                  onConflict: 'polymarket_id',
                  ignoreDuplicates: false,
                })
                .select('id, event_id')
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
          priority: 2, // Higher priority than events to prevent starvation
        }
      );

      // Extract results from operations
      const event = result[0];
      const existingMarket = result[1];
      const upsertResult = result[2];
      const created = existingMarket === null;

      this.logger.info(`Market ${created ? 'created' : 'updated'} with transaction coordination`, {
        context: {
          polymarketId,
          eventId,
          question: polymarketMarket.question,
          marketId: upsertResult.id,
          operation: created ? 'create' : 'update',
          lockKeys,
        },
      });

      return {
        success: true,
        marketId: upsertResult.id,
        eventId: upsertResult.event_id,
        created,
        updated: !created,
      };

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);
      const isDeadlock = this.transactionManager['deadlockDetector'].isDeadlockError(error);

      this.logger.error('Failed to upsert market with transaction coordination', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          polymarketId,
          eventId,
          question: polymarketMarket.question,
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
   * Upserts multiple markets in a batch with transaction coordination
   */
  async upsertMarketsBatch(polymarketMarkets: PolymarketMarket[]): Promise<MarketBatchResult> {
    const operation = 'upsert-markets-batch';

    if (polymarketMarkets.length === 0) {
      return { total: 0, successful: 0, failed: 0, errors: [] };
    }

    this.logger.info(`Starting batch upsert of ${polymarketMarkets.length} markets with transaction coordination`, {
      context: {
        batchSize: polymarketMarkets.length,
        operation,
      },
    });

    const results: MarketUpsertResult[] = [];
    const errors: Array<{ polymarketId: string; error: string }> = [];

    // Group markets by event and create comprehensive lock keys
    const marketsByEvent = new Map<string, PolymarketMarket[]>();
    const marketIds: string[] = [];
    const eventIds: string[] = [];

    for (const market of polymarketMarkets) {
      marketIds.push(market.id);
      if (!marketsByEvent.has(market.event_id)) {
        marketsByEvent.set(market.event_id, []);
      }
      marketsByEvent.get(market.event_id)!.push(market);
    }

    // Get all unique event IDs
    for (const [eventPolymarketId] of marketsByEvent) {
      const event = await this.eventsService.getEventByPolymarketId(eventPolymarketId);
      if (event) {
        eventIds.push(event.id);
      }
    }

    // Create lock keys for all events and markets
    const lockKeys = AdvancedTransactionManager.createLockKeys(eventIds, marketIds);

    try {
      // Process markets in smaller concurrent batches with proper transaction coordination
      const concurrency = 8; // Process up to 8 markets concurrently
      const marketOperations = [];

      for (const market of polymarketMarkets) {
        // Find the event ID for this market
        const event = await this.eventsService.getEventByPolymarketId(market.event_id);
        if (!event) {
          errors.push({
            polymarketId: market.id,
            error: `Event with polymarket_id ${market.event_id} not found`,
          });
          continue;
        }

        marketOperations.push(async () => this.upsertMarket(market, event.id));
      }

      const batchResults = await this.transactionManager.executeConcurrently(
        marketOperations,
        lockKeys,
        concurrency,
        {
          isolationLevel: 'READ_COMMITTED',
          lockTimeout: 60000, // 60 seconds for batch operations
          retryOnDeadlock: true,
          maxRetries: 3,
          backoffMultiplier: 2000,
          priority: 3, // Highest priority for batch operations
        }
      );

      results.push(...batchResults);

    } catch (error) {
      this.logger.error('Batch market upsert failed with transaction coordination', error instanceof Error ? error : new Error(String(error)), {
        context: {
          batchSize: polymarketMarkets.length,
          lockKeys,
        },
      });

      // Fall back to individual processing with additional error handling
      for (const market of polymarketMarkets) {
        try {
          // Find the event ID for this market
          const event = await this.eventsService.getEventByPolymarketId(market.event_id);
          if (!event) {
            errors.push({
              polymarketId: market.id,
              error: `Event with polymarket_id ${market.event_id} not found`,
            });
            continue;
          }

          const result = await this.upsertMarket(market, event.id);
          results.push(result);

          if (!result.success) {
            errors.push({
              polymarketId: market.id,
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
            polymarketId: market.id,
            error: errorMessage,
          });
        }
      }
    }

    const successful = results.filter(r => r.success).length;
    const failed = results.filter(r => !r.success).length;

    this.logger.info(`Batch upsert completed with transaction coordination`, {
      context: {
        total: polymarketMarkets.length,
        successful,
        failed,
        errorRate: failed / polymarketMarkets.length,
        operation,
        lockKeys,
        eventsProcessed: eventIds.length,
      },
    });

    return {
      total: polymarketMarkets.length,
      successful,
      failed,
      errors,
    };
  }

  /**
   * Gets a market by database ID
   */
  async getMarketById(marketId: string, options: MarketQueryOptions = {}): Promise<DatabaseMarket | null> {
    const operation = 'get-market-by-id';

    try {
      let query = this.db.getClient().from('markets').select('*').eq('id', marketId);

      if (options.includeEvent) {
        query = query.select(`
          *,
          events(*)
        `);
      }

      const result = await executeDbOperation(operation, () => query.single());

      return result;

    } catch (error) {
      if (error instanceof DatabaseError && error.message.includes('No rows returned')) {
        return null;
      }

      this.logger.error('Failed to get market by ID', error instanceof Error ? error : new Error(String(error)), {
        context: {
          marketId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets a market by Polymarket ID
   */
  async getMarketByPolymarketId(polymarketId: string, options: MarketQueryOptions = {}): Promise<DatabaseMarket | null> {
    const operation = 'get-market-by-polymarket-id';

    try {
      let query = this.db.getClient().from('markets').select('*').eq('polymarket_id', polymarketId);

      if (options.includeEvent) {
        query = query.select(`
          *,
          events(*)
        `);
      }

      const result = await executeDbOperation(operation, () => query.single());

      return result;

    } catch (error) {
      if (error instanceof DatabaseError && error.message.includes('No rows returned')) {
        return null;
      }

      this.logger.error('Failed to get market by Polymarket ID', error instanceof Error ? error : new Error(String(error)), {
        context: {
          polymarketId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Lists markets with optional filtering and pagination
   */
  async listMarkets(options: MarketQueryOptions = {}): Promise<{ markets: DatabaseMarket[]; total: number }> {
    const operation = 'list-markets';

    try {
      let query = this.db.getClient().from('markets').select('*', { count: 'exact' });

      // Apply filters
      if (options.filters) {
        const { filters } = options;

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
          // Markets don't have tags directly, but we can filter through events
          query = query.in('event_id',
            this.db.getClient().from('events').select('id').contains('tags', filters.tags)
          );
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
          // Default sorting by volume and activity
          query = query.order('active', { ascending: false })
                       .order('volume_24h', { ascending: false })
                       .order('last_ingested_at', { ascending: false });
        }
      } else {
        // Default sorting
        query = query.order('active', { ascending: false })
                     .order('volume_24h', { ascending: false })
                     .order('last_ingested_at', { ascending: false });
      }

      // Include event if requested
      if (options.includeEvent) {
        query = query.select(`
          *,
          events(*)
        `);
      }

      const result = await executeDbOperation(operation, () => query);

      return {
        markets: result.data || [],
        total: result.count || 0,
      };

    } catch (error) {
      this.logger.error('Failed to list markets', error instanceof Error ? error : new Error(String(error)), {
        context: {
          operation,
          options,
        },
      });

      throw error;
    }
  }

  /**
   * Gets markets by event ID
   */
  async getMarketsByEventId(eventId: string, options: MarketQueryOptions = {}): Promise<DatabaseMarket[]> {
    const operation = 'get-markets-by-event-id';

    try {
      let query = this.db.getClient()
        .from('markets')
        .select('*')
        .eq('event_id', eventId);

      if (options.includeEvent) {
        query = query.select(`
          *,
          events(*)
        `);
      }

      query = query.order('volume_24h', { ascending: false });

      const result = await executeDbOperation(operation, () => query);

      return result || [];

    } catch (error) {
      this.logger.error('Failed to get markets by event ID', error instanceof Error ? error : new Error(String(error)), {
        context: {
          eventId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Searches markets based on various criteria
   */
  async searchMarkets(params: MarketSearchParams): Promise<{ markets: DatabaseMarket[]; total: number }> {
    const operation = 'search-markets';

    try {
      let query = this.db.getClient().from('markets').select('*', { count: 'exact' });

      // Text search in question, description, and slug
      if (params.query) {
        query = query.or(`
          question.ilike.%${params.query}%,
          description.ilike.%${params.query}%,
          slug.ilike.%${params.query}%
        `);
      }

      // Event filter
      if (params.eventId) {
        query = query.eq('event_id', params.eventId);
      }

      // Condition ID filter
      if (params.conditionId) {
        query = query.eq('condition_id', params.conditionId);
      }

      // Market type filter
      if (params.marketType) {
        query = query.eq('market_type', params.marketType);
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

      // Price range filter (using last trade price)
      if (params.priceRange) {
        query = query
          .gte('last_trade_price', params.priceRange.min)
          .lte('last_trade_price', params.priceRange.max);
      }

      // Boolean filters
      if (params.active !== undefined) {
        query = query.eq('active', params.active);
      }

      if (params.resolved !== undefined) {
        query = query.eq('closed', params.resolved);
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
                   .order('last_trade_price', { ascending: false })
                   .order('last_ingested_at', { ascending: false });

      const result = await executeDbOperation(operation, () => query);

      return {
        markets: result.data || [],
        total: result.count || 0,
      };

    } catch (error) {
      this.logger.error('Failed to search markets', error instanceof Error ? error : new Error(String(error)), {
        context: {
          operation,
          params,
        },
      });

      throw error;
    }
  }

  /**
   * Updates the last_ingested_at timestamp for a market
   */
  async updateIngestionTimestamp(marketId: string): Promise<void> {
    const operation = 'update-market-ingestion-timestamp';

    try {
      await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('markets')
          .update({ last_ingested_at: new Date().toISOString() })
          .eq('id', marketId)
      );

    } catch (error) {
      this.logger.error('Failed to update market ingestion timestamp', error instanceof Error ? error : new Error(String(error)), {
        context: {
          marketId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Deletes a market (soft delete by archiving)
   */
  async deleteMarket(marketId: string): Promise<void> {
    const operation = 'delete-market';

    try {
      await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('markets')
          .update({ archived: true })
          .eq('id', marketId)
      );

      this.logger.info('Market deleted (archived)', {
        context: {
          marketId,
          operation,
        },
      });

    } catch (error) {
      this.logger.error('Failed to delete market', error instanceof Error ? error : new Error(String(error)), {
        context: {
          marketId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets markets by condition ID
   */
  async getMarketsByConditionId(conditionId: string): Promise<DatabaseMarket[]> {
    const operation = 'get-markets-by-condition-id';

    try {
      const result = await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('markets')
          .select('*')
          .eq('condition_id', conditionId)
          .order('volume_24h', { ascending: false })
      );

      return result || [];

    } catch (error) {
      this.logger.error('Failed to get markets by condition ID', error instanceof Error ? error : new Error(String(error)), {
        context: {
          conditionId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets markets that need to be updated based on last_ingested_at
   */
  async getStaleMarkets(hoursAgo: number = 24, limit: number = 100): Promise<DatabaseMarket[]> {
    const operation = 'get-stale-markets';

    try {
      const cutoffTime = new Date(Date.now() - hoursAgo * 60 * 60 * 1000);

      const result = await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('markets')
          .select('*')
          .eq('active', true)
          .lt('last_ingested_at', cutoffTime.toISOString())
          .order('last_ingested_at', { ascending: true })
          .limit(limit)
      );

      return result || [];

    } catch (error) {
      this.logger.error('Failed to get stale markets', error instanceof Error ? error : new Error(String(error)), {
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
   * Gets market analytics and statistics
   */
  async getMarketAnalytics(): Promise<MarketAnalytics> {
    const operation = 'get-market-analytics';

    try {
      const [totalResult, activeResult, resolvedResult, volumeResult, typeResult] = await Promise.all([
        executeDbOperation('count-total-markets', () =>
          this.db.getClient().from('markets').select('*', { count: 'exact', head: true })
        ),
        executeDbOperation('count-active-markets', () =>
          this.db.getClient().from('markets').select('*', { count: 'exact', head: true }).eq('active', true)
        ),
        executeDbOperation('count-resolved-markets', () =>
          this.db.getClient().from('markets').select('*', { count: 'exact', head: true }).eq('closed', true)
        ),
        executeDbOperation('sum-total-volume', () =>
          this.db.getClient()
            .from('markets')
            .select('volume_total')
            .not('volume_total', 'is', null)
        ),
        executeDbOperation('get-market-types', () =>
          this.db.getClient()
            .from('markets')
            .select('market_type')
            .not('market_type', 'is', null)
        ),
      ]);

      // Calculate total volume
      const totalVolume = volumeResult?.reduce((sum, market) => sum + (market.volume_total || 0), 0) || 0;

      // Calculate average price change (simplified)
      const priceChangeResult = await executeDbOperation('get-avg-price-change', () =>
        this.db.getClient()
          .from('markets')
          .select('one_day_price_change')
          .eq('active', true)
          .not('one_day_price_change', 'is', null)
          .limit(100)
      );

      const avgPriceChange24h = priceChangeResult?.length > 0
        ? priceChangeResult.reduce((sum, market) => sum + (market.one_day_price_change || 0), 0) / priceChangeResult.length
        : 0;

      // Group markets by type
      const marketsByType: Record<string, number> = {};
      typeResult?.forEach(market => {
        if (market.market_type) {
          marketsByType[market.market_type] = (marketsByType[market.market_type] || 0) + 1;
        }
      });

      return {
        totalMarkets: totalResult.count || 0,
        activeMarkets: activeResult.count || 0,
        resolvedMarkets: resolvedResult.count || 0,
        totalVolume,
        avgPriceChange24h,
        marketsByType,
      };

    } catch (error) {
      this.logger.error('Failed to get market analytics', error instanceof Error ? error : new Error(String(error)), {
        context: {
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets top performing markets by volume
   */
  async getTopMarketsByVolume(limit: number = 50, timeFrame: '24h' | '7d' | '30d' = '24h'): Promise<DatabaseMarket[]> {
    const operation = 'get-top-markets-by-volume';

    try {
      const volumeColumn = timeFrame === '24h' ? 'volume_24h' :
                          timeFrame === '7d' ? 'volume_1wk' : 'volume_1mo';

      const result = await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('markets')
          .select('*')
          .eq('active', true)
          .not(volumeColumn, 'is', null)
          .gt(volumeColumn, 0)
          .order(volumeColumn, { ascending: false })
          .limit(limit)
      );

      return result || [];

    } catch (error) {
      this.logger.error('Failed to get top markets by volume', error instanceof Error ? error : new Error(String(error)), {
        context: {
          limit,
          timeFrame,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Converts a PolymarketMarket to the complete database format (78 fields)
   * Handles NULL values properly for Polymarket API instability
   */
  private convertPolymarketMarketToDatabase(market: PolymarketMarket, eventId: UUIDString): Partial<DatabaseMarket> {
    const now = new Date().toISOString();
    const stabilityWarnings: Array<{ field: string; value: any; expectedType: string; reason: string }> = [];

    // Comprehensive field mappings for all 78 fields
    const mappings = [
      // Required fields
      { apiField: 'id', dbField: 'polymarket_id' as keyof DatabaseMarket, required: true },
      { apiField: 'event_id', dbField: 'event_id' as keyof DatabaseMarket, defaultValue: eventId },

      // Identity (8 fields)
      { apiField: 'question', dbField: 'question' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'description', dbField: 'description' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'slug', dbField: 'slug' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'condition_id', dbField: 'condition_id' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'resolution_source', dbField: 'resolution_source' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'market_type', dbField: 'market_type' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'short_description', dbField: 'short_description' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'long_description', dbField: 'long_description' as keyof DatabaseMarket, defaultValue: null },

      // Dates (10 fields) - All TIMESTAMPTZ
      { apiField: 'start_date', dbField: 'start_date' as keyof DatabaseMarket, transform: safeDate },
      { apiField: 'end_date', dbField: 'end_date' as keyof DatabaseMarket, transform: safeDate },
      { apiField: 'closed_time', dbField: 'closed_time' as keyof DatabaseMarket, transform: safeDate },
      { apiField: 'created_at', dbField: 'created_at_raw' as keyof DatabaseMarket, transform: safeDate },
      { apiField: 'updated_at', dbField: 'updated_at_raw' as keyof DatabaseMarket, transform: safeDate },
      { apiField: 'resolve_time', dbField: 'resolve_time' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'uma_end_date', dbField: 'uma_end_date' as keyof DatabaseMarket, transform: safeDate },
      { apiField: 'game_start_time', dbField: 'game_start_time' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'game_end_time', dbField: 'game_end_time' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'last_price_update', dbField: 'last_price_update' as keyof DatabaseMarket, defaultValue: null },

      // ISO Date Strings (4 fields)
      { apiField: 'end_date_iso', dbField: 'end_date_iso' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'start_date_iso', dbField: 'start_date_iso' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'uma_end_date_iso', dbField: 'uma_end_date_iso' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'resolve_time_iso', dbField: 'resolve_time_iso' as keyof DatabaseMarket, defaultValue: null },

      // Arrays (8 fields) - Various array types
      { apiField: 'outcome_titles', dbField: 'outcome_titles' as keyof DatabaseMarket, transform: (v) => safeArray(v, []) },
      { apiField: 'outcome_prices', dbField: 'outcome_prices' as keyof DatabaseMarket, transform: (v) => safeArray(v, []).map(p => String(p)) },
      { apiField: 'clob_token_ids', dbField: 'clob_token_ids' as keyof DatabaseMarket, transform: (v) => safeArray(v, []) },
      { apiField: 'uma_resolution_statuses', dbField: 'uma_resolution_statuses' as keyof DatabaseMarket, transform: (v) => safeArray(v, []) },
      { apiField: 'outcomes', dbField: 'outcomes' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'outcome_token_ids', dbField: 'outcome_token_ids' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'collateral_tokens', dbField: 'collateral_tokens' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'price_history', dbField: 'price_history' as keyof DatabaseMarket, defaultValue: null },

      // Media (8 fields)
      { apiField: 'image', dbField: 'image' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'icon', dbField: 'icon' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'banner_image', dbField: 'banner_image' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'card_image', dbField: 'card_image' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'twitter_card_location', dbField: 'twitter_card_location' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'twitter_card_last_refreshed', dbField: 'twitter_card_last_refreshed' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'twitter_card_last_validated', dbField: 'twitter_card_last_validated' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'custom_image', dbField: 'custom_image' as keyof DatabaseMarket, defaultValue: null },

      // Addresses (10 fields) - All TEXT with null defaults
      { apiField: 'market_maker_address', dbField: 'market_maker_address' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'updated_by', dbField: 'updated_by' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'submitted_by', dbField: 'submitted_by' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'resolved_by', dbField: 'resolved_by' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'question_id', dbField: 'question_id' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'mailchimp_tag', dbField: 'mailchimp_tag' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'clob_address', dbField: 'clob_address' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'fpmm_address', dbField: 'fpmm_address' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'uma_address', dbField: 'uma_address' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'rewards_address', dbField: 'rewards_address' as keyof DatabaseMarket, defaultValue: null },

      // Flags (32 fields) - All BOOLEAN with defaults
      { apiField: 'active', dbField: 'active' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'closed', dbField: 'closed' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'archived', dbField: 'archived' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'restricted', dbField: 'restricted' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'featured', dbField: 'featured' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'new', dbField: 'new' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'sent_discord', dbField: 'sent_discord' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'enable_orderbook', dbField: 'enable_orderbook' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'wide_format', dbField: 'wide_format' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'clear_book_on_start', dbField: 'clear_book_on_start' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'manual_activation', dbField: 'manual_activation' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'neg_risk_other', dbField: 'neg_risk_other' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'fpmm_live', dbField: 'fpmm_live' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'ready', dbField: 'ready' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'funded', dbField: 'funded' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'cyom', dbField: 'cyom' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'approved', dbField: 'approved' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'pagerduty_notification_enabled', dbField: 'pagerduty_notification_enabled' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'ready_for_cron', dbField: 'ready_for_cron' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'holding_rewards_enabled', dbField: 'holding_rewards_enabled' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'rfq_enabled', dbField: 'rfq_enabled' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'fees_enabled', dbField: 'fees_enabled' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'enable_making', dbField: 'enable_making' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'enable_sabo_bet', dbField: 'enable_sabo_bet' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'custom_outcomes', dbField: 'custom_outcomes' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'is_sabo', dbField: 'is_sabo' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'is_neg_risk', dbField: 'is_neg_risk' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'is_scalar', dbField: 'is_scalar' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'is_dynamic', dbField: 'is_dynamic' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'is_permissions_protected', dbField: 'is_permissions_protected' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'is_automated', dbField: 'is_automated' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },
      { apiField: 'requires_whitelist', dbField: 'requires_whitelist' as keyof DatabaseMarket, transform: (v) => safeBoolean(v, false) },

      // Core Numbers (8 fields) - All NUMERIC with 0 defaults
      { apiField: 'liquidity', dbField: 'liquidity' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_total', dbField: 'volume_total' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_24h', dbField: 'volume_24h' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'liquidity_num', dbField: 'liquidity_num' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'competitive', dbField: 'competitive' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'min_price', dbField: 'min_price' as keyof DatabaseMarket, defaultValue: 0 },
      { apiField: 'max_price', dbField: 'max_price' as keyof DatabaseMarket, defaultValue: 1 },
      { apiField: 'tick_size', dbField: 'tick_size' as keyof DatabaseMarket, defaultValue: 0.01 },

      // Optional Numbers (10 fields) - All NUMERIC with null defaults
      { apiField: 'fee', dbField: 'fee' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'volume_num', dbField: 'volume_num' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'group_item_threshold', dbField: 'group_item_threshold' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'rewards_min_size', dbField: 'rewards_min_size' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'rewards_max_spread', dbField: 'rewards_max_spread' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'spread', dbField: 'spread' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'maker_fee', dbField: 'maker_fee' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'taker_fee', dbField: 'taker_fee' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'staking_fee', dbField: 'staking_fee' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'protocol_fee', dbField: 'protocol_fee' as keyof DatabaseMarket, defaultValue: null },

      // Price Changes (7 fields) - All NUMERIC with null defaults
      { apiField: 'one_day_price_change', dbField: 'one_day_price_change' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'one_hour_price_change', dbField: 'one_hour_price_change' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'one_week_price_change', dbField: 'one_week_price_change' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'one_month_price_change', dbField: 'one_month_price_change' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'one_year_price_change', dbField: 'one_year_price_change' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'one_day_volume_change', dbField: 'one_day_volume_change' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'one_hour_volume_change', dbField: 'one_hour_volume_change' as keyof DatabaseMarket, defaultValue: null },

      // Price Data (8 fields) - All NUMERIC with null defaults
      { apiField: 'last_trade_price', dbField: 'last_trade_price' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'best_bid', dbField: 'best_bid' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'best_ask', dbField: 'best_ask' as keyof DatabaseMarket, transform: (v) => safeNumber(v, null) },
      { apiField: 'last_price', dbField: 'last_price' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'current_price', dbField: 'current_price' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'reference_price', dbField: 'reference_price' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'settlement_price', dbField: 'settlement_price' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'final_price', dbField: 'final_price' as keyof DatabaseMarket, defaultValue: null },

      // Volume Breakdown (12 fields) - All NUMERIC with 0 defaults
      { apiField: 'volume_1wk', dbField: 'volume_1wk' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_1mo', dbField: 'volume_1mo' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_1yr', dbField: 'volume_1yr' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_1wk_amm', dbField: 'volume_1wk_amm' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_1mo_amm', dbField: 'volume_1mo_amm' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_1yr_amm', dbField: 'volume_1yr_amm' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_1wk_clob', dbField: 'volume_1wk_clob' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_1mo_clob', dbField: 'volume_1mo_clob' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_1yr_clob', dbField: 'volume_1yr_clob' as keyof DatabaseMarket, transform: (v) => safeNumber(v, 0) },
      { apiField: 'volume_24h_amm', dbField: 'volume_24h_amm' as keyof DatabaseMarket, defaultValue: 0 },
      { apiField: 'volume_24h_clob', dbField: 'volume_24h_clob' as keyof DatabaseMarket, defaultValue: 0 },
      { apiField: 'share_volume', dbField: 'share_volume' as keyof DatabaseMarket, defaultValue: 0 },

      // Other Numbers (5 fields)
      { apiField: 'open_interest', dbField: 'open_interest' as keyof DatabaseMarket, defaultValue: 0 },
      { apiField: 'total_trades', dbField: 'total_trades' as keyof DatabaseMarket, defaultValue: 0 },
      { apiField: 'unique_traders', dbField: 'unique_traders' as keyof DatabaseMarket, defaultValue: 0 },
      { apiField: 'funding_rate', dbField: 'funding_rate' as keyof DatabaseMarket, defaultValue: 0 },
      { apiField: 'settlement_fee_rate', dbField: 'settlement_fee_rate' as keyof DatabaseMarket, defaultValue: 0 },

      // Resolution Data (6 fields)
      { apiField: 'group_item_title', dbField: 'group_item_title' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'uma_resolution_status', dbField: 'uma_resolution_status' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'creator', dbField: 'creator' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'resolution_title', dbField: 'resolution_title' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'winner_index', dbField: 'winner_index' as keyof DatabaseMarket, defaultValue: null },
      { apiField: 'winning_outcome', dbField: 'winning_outcome' as keyof DatabaseMarket, defaultValue: null },
    ];

    // Transform the API response using mappings
    const transformedData = transformApiResponse<DatabaseMarket>(market, mappings);

    // Add metadata
    const finalData = {
      ...transformedData,
      last_ingested_at: now,
      ingestion_version: 1,
      data_source: 'polymarket-api',
    };

    // Log stability warnings if any occurred during transformation
    if (stabilityWarnings.length > 0) {
      logApiStabilityWarning('market-conversion', stabilityWarnings);
    }

    return finalData;
  }
}

// =============================================================================
// Global Service Instance
// =============================================================================

let _marketsService: MarketsDatabaseService | null = null;

/**
 * Gets the global markets database service instance
 */
export function getMarketsDatabaseService(): MarketsDatabaseService {
  if (_marketsService === null) {
    _marketsService = new MarketsDatabaseService();
  }
  return _marketsService;
}

// =============================================================================
// Export
// =============================================================================

export default {
  MarketsDatabaseService,
  getMarketsDatabaseService,
};
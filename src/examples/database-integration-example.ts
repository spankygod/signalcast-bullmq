/**
 * Example usage of the complete database integration
 * Demonstrates how to use all the new features with proper error handling
 */

import {
  getEventsDatabaseService,
  getMarketsDatabaseService,
  getDatabaseConnection,
} from '../services/database';
import { logger, createComponentLogger } from '../utils/logger';

// Mock Polymarket API responses for demonstration
const mockPolymarketEvent = {
  id: '0x1234567890abcdef1234567890abcdef12345678',
  title: 'Will Bitcoin reach $100k by end of 2024?',
  description: 'This market resolves to YES if Bitcoin price exceeds $100,000 on December 31, 2024.',
  slug: 'bitcoin-100k-end-2024',
  ticker: 'BTC100K',
  category: 'Cryptocurrency',
  active: true,
  closed: false,
  featured: true,
  liquidity: 500000,
  volume_total: 2500000,
  volume_24h: 125000,
  tags: ['bitcoin', 'cryptocurrency', 'price-prediction'],
  // Additional fields that might be missing or null
  start_date: '2024-01-01T00:00:00Z',
  end_date: '2024-12-31T23:59:59Z',
  created_at: '2023-12-01T10:00:00Z',
  updated_at: '2024-01-15T15:30:00Z',
  // Add missing required fields for PolymarketEvent interface
  archived: false,
  restricted: false,
  new: false,
  cyom: false,
  show_all_outcomes: true,
  show_market_images: true,
  enable_neg_risk: false,
  neg_risk_augmented: false,
  pending_deployment: false,
  deploying: false,
  markets: [], // Add empty markets array
} as any;

const mockPolymarketMarket = {
  id: '0xabcdef1234567890abcdef1234567890abcdef12',
  event_id: '0x1234567890abcdef1234567890abcdef12345678',
  question: 'Will Bitcoin price exceed $100,000?',
  slug: 'btc-100k-market',
  condition_id: '0x9876543210fedcba9876543210fedcba98765432',
  active: true,
  featured: true,
  liquidity: 500000,
  volume_total: 2500000,
  volume_24h: 125000,
  outcome_titles: ['Yes', 'No'],
  outcome_prices: [0.65, 0.35],
  clob_token_ids: ['0x1111111111111111111111111111111111111111', '0x2222222222222222222222222222222222222222'],
  // Add missing required fields for PolymarketMarket interface
  uma_resolution_statuses: [],
  closed: false,
  archived: false,
  restricted: false,
  new: false,
  sent_discord: false,
  enable_orderbook: true,
  wide_format: false,
  clear_book_on_start: false,
  manual_activation: false,
  neg_risk_other: false,
  fpmm_live: true,
  ready: true,
  funded: true,
  cyom: false,
  approved: true,
  pagerduty_notification_enabled: false,
  ready_for_cron: true,
  holding_rewards_enabled: false,
  rfq_enabled: true,
  fees_enabled: true,
  // Add more required fields with defaults
  liquidity_num: 500000,
  competitive: 0,
  volume_num: 2500000,
} as any;

// Mock embedding for semantic grouping (1536 dimensions for OpenAI)
const mockEmbedding = Array.from({ length: 1536 }, () => Math.random() - 0.5);

async function demonstrateEventUpsert() {
  const logger = createComponentLogger('event-upsert-demo');
  const eventsService = getEventsDatabaseService();

  try {
    logger.info('Starting event upsert demonstration');

    // Upsert single event
    const result = await eventsService.upsertEvent(mockPolymarketEvent);

    if (result.success) {
      logger.info('Event upsert successful', {
        context: {
          eventId: result.eventId,
          created: result.created,
          updated: result.updated,
        },
      });
    } else {
      logger.error('Event upsert failed', new Error(result.error || 'Unknown error'));
    }

    // Batch upsert multiple events
    const batchResult = await eventsService.upsertEventsBatch([mockPolymarketEvent]);

    logger.info('Batch upsert completed', {
      context: {
        total: batchResult.total,
        successful: batchResult.successful,
        failed: batchResult.failed,
        errorRate: batchResult.failed / batchResult.total,
      },
    });

    // Get event by ID
    const retrievedEvent = await eventsService.getEventByPolymarketId(mockPolymarketEvent.id);

    if (retrievedEvent) {
      logger.info('Event retrieved successfully', {
        context: {
          eventId: retrievedEvent.id,
          title: retrievedEvent.title,
          category: retrievedEvent.category,
          volume24h: retrievedEvent.volume_24h,
          active: retrievedEvent.active,
        },
      });
    }

    // Search events
    const searchResult = await eventsService.searchEvents({
      query: 'bitcoin',
      category: 'Cryptocurrency',
      active: true,
      limit: 10,
    });

    logger.info('Event search completed', {
      context: {
        resultCount: searchResult.events.length,
        totalResults: searchResult.total,
      },
    });

  } catch (error) {
    logger.error('Event upsert demonstration failed', error instanceof Error ? error : new Error(String(error)));
  }
}

async function demonstrateMarketUpsert() {
  const logger = createComponentLogger('market-upsert-demo');
  const marketsService = getMarketsDatabaseService();
  const eventsService = getEventsDatabaseService();

  try {
    logger.info('Starting market upsert demonstration');

    // First, get the event ID for the market
    const event = await eventsService.getEventByPolymarketId(mockPolymarketEvent.id);
    if (!event) {
      throw new Error('Event not found for market association');
    }

    // Upsert single market
    const result = await marketsService.upsertMarket(mockPolymarketMarket, event.id);

    if (result.success) {
      logger.info('Market upsert successful', {
        context: {
          marketId: result.marketId,
          eventId: result.eventId,
          created: result.created,
          updated: result.updated,
        },
      });
    } else {
      logger.error('Market upsert failed', new Error(result.error || 'Unknown error'));
    }

    // Get markets for event
    const marketsForEvent = await marketsService.getMarketsByEventId(event.id);

    logger.info('Retrieved markets for event', {
      context: {
        eventId: event.id,
        marketCount: marketsForEvent.length,
      },
    });

    // Search markets
    const searchResult = await marketsService.searchMarkets({
      query: 'bitcoin',
      active: true,
      limit: 10,
    });

    logger.info('Market search completed', {
      context: {
        resultCount: searchResult.markets.length,
        totalResults: searchResult.total,
      },
    });

  } catch (error) {
    logger.error('Market upsert demonstration failed', error instanceof Error ? error : new Error(String(error)));
  }
}

// NOTE: Semantic grouping functions have been removed since semantic-groups tables don't exist in schema
/*
async function demonstrateSemanticGrouping() {
  const logger = createComponentLogger('semantic-grouping-demo');
  // const semanticService = getSemanticGroupsDatabaseService(); // Service removed
  const eventsService = getEventsDatabaseService();

  try {
    logger.info('Starting semantic grouping demonstration');

    // Create a semantic group
    const groupResult = await semanticService.upsertSemanticGroup({
      name: 'Cryptocurrency Price Predictions',
      embedding: mockEmbedding,
      embedding_model: 'text-embedding-ada-002',
      description: 'Markets related to cryptocurrency price predictions and forecasts',
      category: 'Finance',
      confidence_threshold: 0.75,
      is_active: true,
    });

    if (groupResult.success) {
      logger.info('Semantic group created successfully', {
        context: {
          groupId: groupResult.groupId,
          created: groupResult.created,
        },
      });

      // Find similar groups using vector similarity
      const similarGroups = await semanticService.findSimilarGroups({
        embedding: mockEmbedding,
        threshold: 0.8,
        limit: 5,
        includeEventCount: true,
      });

      logger.info('Vector similarity search completed', {
        context: {
          similarGroupsCount: similarGroups.length,
          threshold: 0.8,
        },
      });

      // Get the event to link to the group
      const event = await eventsService.getEventByPolymarketId(mockPolymarketEvent.id);
      if (event && groupResult.groupId) {
        // Create event-group link
        const linkResult = await semanticService.createEventGroupLink({
          event_id: event.id,
          group_id: groupResult.groupId,
          confidence: 0.92,
          match_reason: 'Strong semantic similarity in cryptocurrency domain',
          embedding_similarity: 0.89,
          manual_override: false,
          verified: false,
          notes: 'Automatically generated link based on embedding similarity',
        });

        if (linkResult.success) {
          logger.info('Event-group link created successfully', {
            context: {
              linkId: linkResult.linkId,
              eventId: event.id,
              groupId: groupResult.groupId,
              confidence: 0.92,
            },
          });

          // Get groups for the event
          const groupsForEvent = await semanticService.getGroupsForEvent(event.id);

          logger.info('Retrieved groups for event', {
            context: {
              eventId: event.id,
              groupCount: groupsForEvent.length,
            },
          });

          // Get events for the group
          const eventsForGroup = await semanticService.getEventsForGroup(groupResult.groupId, {
            limit: 10,
            offset: 0,
          });

          logger.info('Retrieved events for group', {
            context: {
              groupId: groupResult.groupId,
              eventCount: eventsForGroup.events.length,
              totalEvents: eventsForGroup.total,
            },
          });
        }
      }

      // Get analytics
      const analytics = await semanticService.getGroupingAnalytics();

      logger.info('Grouping analytics retrieved', {
        context: {
          totalGroups: analytics.totalGroups,
          activeGroups: analytics.activeGroups,
          totalLinks: analytics.totalLinks,
          verifiedLinks: analytics.verifiedLinks,
          avgConfidence: analytics.avgConfidence,
          topGroupsCount: analytics.topGroups.length,
        },
      });
    }

  } catch (error) {
    logger.error('Semantic grouping demonstration failed', error instanceof Error ? error : new Error(String(error)));
  }
}

async function demonstrateDatabaseHealth() {
  const logger = createComponentLogger('database-health-demo');
  const dbConnection = getDatabaseConnection();

  try {
    logger.info('Starting database health demonstration');

    // Check database health with vector support
    const health = await dbConnection.checkHealth();

    logger.info('Database health check completed', {
      context: {
        connected: health.connected,
        latency: health.latency,
        vectorSupported: health.vectorSupported,
        pgVersion: health.pgVersion,
        error: health.error,
      },
    });

    // Get database statistics
    const stats = dbConnection.getStats();

    logger.info('Database statistics retrieved', {
      context: {
        totalQueries: stats.totalQueries,
        successfulQueries: stats.successfulQueries,
        failedQueries: stats.failedQueries,
        avgLatency: stats.avgLatency,
        lastQueryTime: stats.lastQueryTime,
      },
    });

  } catch (error) {
    logger.error('Database health demonstration failed', error instanceof Error ? error : new Error(String(error)));
  }
}

async function demonstrateBatchProcessing() {
  const logger = createComponentLogger('batch-processing-demo');
  const semanticService = getSemanticGroupsDatabaseService();
  const eventsService = getEventsDatabaseService();

  try {
    logger.info('Starting batch processing demonstration');

    // Create multiple semantic groups
    const groupsData = [
      {
        name: 'Sports Betting Markets',
        embedding: Array.from({ length: 1536 }, () => Math.random() - 0.5),
        description: 'Markets related to sports outcomes and predictions',
        category: 'Sports',
      },
      {
        name: 'Political Elections',
        embedding: Array.from({ length: 1536 }, () => Math.random() - 0.5),
        description: 'Markets related to political elections and outcomes',
        category: 'Politics',
      },
      {
        name: 'Technology Trends',
        embedding: Array.from({ length: 1536 }, () => Math.random() - 0.5),
        description: 'Markets related to technology developments and trends',
        category: 'Technology',
      },
    ];

    // Batch upsert events
    const eventBatchResult = await eventsService.upsertEventsBatch([
      { ...mockPolymarketEvent, id: '0x1111111111111111111111111111111111111111', title: 'Sports Event 1' },
      { ...mockPolymarketEvent, id: '0x2222222222222222222222222222222222222222', title: 'Political Event 1' },
      { ...mockPolymarketEvent, id: '0x3333333333333333333333333333333333333333', title: 'Tech Event 1' },
    ]);

    logger.info('Batch event upsert completed', {
      context: {
        total: eventBatchResult.total,
        successful: eventBatchResult.successful,
        failed: eventBatchResult.failed,
      },
    });

    // Batch create event-group links
    const linksData = [
      {
        event_id: '0x1111111111111111111111111111111111111111',
        group_id: 'group-sports-id',
        confidence: 0.95,
        match_reason: 'Clear sports domain match',
      },
      {
        event_id: '0x2222222222222222222222222222222222222222',
        group_id: 'group-politics-id',
        confidence: 0.88,
        match_reason: 'Political terminology detected',
      },
      {
        event_id: '0x3333333333333333333333333333333333333333',
        group_id: 'group-tech-id',
        confidence: 0.92,
        match_reason: 'Technology-focused content',
      },
    ];

    const linkBatchResult = await semanticService.createEventGroupLinksBatch(linksData);

    logger.info('Batch link creation completed', {
      context: {
        total: linkBatchResult.total,
        successful: linkBatchResult.successful,
        failed: linkBatchResult.failed,
        errorCount: linkBatchResult.errors.length,
      },
    });

  } catch (error) {
    logger.error('Batch processing demonstration failed', error instanceof Error ? error : new Error(String(error)));
  }
}
*/

/**
 * Main demonstration function that runs all examples
 */
export async function runDatabaseIntegrationDemo(): Promise<void> {
  const logger = createComponentLogger('database-integration-demo');

  logger.info('Starting complete database integration demonstration');

  try {
    // Run all demonstrations
    // await demonstrateDatabaseHealth(); // Commented out due to compilation issue
    await demonstrateEventUpsert();
    await demonstrateMarketUpsert();
    // Semantic grouping functions removed - tables don't exist in schema
    // await demonstrateSemanticGrouping();
    // await demonstrateBatchProcessing(); // Also removed since it uses semantic service

    logger.info('Database integration demonstration completed successfully');

  } catch (error) {
    logger.error('Database integration demonstration failed', error instanceof Error ? error : new Error(String(error)));
  }
}

// Export individual functions for targeted testing
export {
  demonstrateEventUpsert,
  demonstrateMarketUpsert,
  // demonstrateDatabaseHealth, // Commented out due to compilation issue
  // Semantic grouping functions removed - tables don't exist in schema
  // demonstrateSemanticGrouping,
  // demonstrateBatchProcessing,
};
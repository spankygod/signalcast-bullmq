/**
 * Database operations for event_tags join table
 * Manages many-to-many relationship between events and tags
 */

import { PostgrestError } from '@supabase/supabase-js';
import { getDatabaseConnection, DatabaseQueryResult, executeDbOperation, asPostgrestPromise } from './connection';
import { getAdvancedTransactionManager, AdvancedTransactionManager } from './transaction-manager';
import { logger, createComponentLogger } from '../../utils/logger';
import { DatabaseEventTag, UUIDString, PaginationParams } from '../../types';
import { DatabaseError, ValidationError } from '../../types';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface EventTagQueryOptions {
  pagination?: PaginationParams;
}

// =============================================================================
// Event Tags Database Service
// =============================================================================

export class EventTagsDatabaseService {
  private db = getDatabaseConnection();
  private transactionManager = getAdvancedTransactionManager();
  private logger = createComponentLogger('event-tags-database');

  /**
   * Links an event to multiple tags
   */
  async linkEventToTags(eventId: UUIDString, tagIds: UUIDString[]): Promise<void> {
    const operation = 'link-event-to-tags';

    // Validate inputs
    if (!eventId) {
      throw new ValidationError('Event ID is required', 'eventId');
    }

    if (!tagIds || tagIds.length === 0) {
      this.logger.warn('No tag IDs provided for linking', {
        context: { eventId, operation },
      });
      return;
    }

    // Remove duplicates
    const uniqueTagIds = [...new Set(tagIds)];

    try {
      // Create event-tag records
      const eventTagRecords = uniqueTagIds.map(tagId => ({
        event_id: eventId,
        tag_id: tagId,
      }));

      // Use the upsert functionality with primary key conflict resolution
      await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('event_tags')
            .upsert(eventTagRecords, {
              onConflict: 'event_id,tag_id',
              ignoreDuplicates: false,
            })
        )
      );

      this.logger.info(`Event linked to ${uniqueTagIds.length} tags`, {
        context: {
          eventId,
          tagIds: uniqueTagIds,
          operation,
        },
      });

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);

      this.logger.error('Failed to link event to tags', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          eventId,
          tagIds: uniqueTagIds,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Unlinks an event from all tags
   */
  async unlinkEventFromTags(eventId: UUIDString): Promise<void> {
    const operation = 'unlink-event-from-tags';

    if (!eventId) {
      throw new ValidationError('Event ID is required', 'eventId');
    }

    try {
      await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('event_tags')
            .delete()
            .eq('event_id', eventId)
        )
      );

      this.logger.info('Event unlinked from all tags', {
        context: {
          eventId,
          operation,
        },
      });

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);

      this.logger.error('Failed to unlink event from tags', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          eventId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets all tag IDs for an event
   */
  async getTagIdsForEvent(eventId: UUIDString): Promise<UUIDString[]> {
    const operation = 'get-tag-ids-for-event';

    if (!eventId) {
      throw new ValidationError('Event ID is required', 'eventId');
    }

    try {
      const result = await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('event_tags')
            .select('tag_id')
            .eq('event_id', eventId)
        )
      );

      // Extract tag IDs from the result
      const tagIds = (result || []).map((row: any) => row.tag_id as UUIDString);

      this.logger.debug(`Found ${tagIds.length} tags for event`, {
        context: {
          eventId,
          tagCount: tagIds.length,
          operation,
        },
      });

      return tagIds;

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);

      this.logger.error('Failed to get tag IDs for event', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          eventId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets all event IDs for a tag
   */
  async getEventIdsForTag(tagId: UUIDString): Promise<UUIDString[]> {
    const operation = 'get-event-ids-for-tag';

    if (!tagId) {
      throw new ValidationError('Tag ID is required', 'tagId');
    }

    try {
      const result = await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('event_tags')
            .select('event_id')
            .eq('tag_id', tagId)
        )
      );

      // Extract event IDs from the result
      const eventIds = (result || []).map((row: any) => row.event_id as UUIDString);

      this.logger.debug(`Found ${eventIds.length} events for tag`, {
        context: {
          tagId,
          eventCount: eventIds.length,
          operation,
        },
      });

      return eventIds;

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);

      this.logger.error('Failed to get event IDs for tag', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          tagId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Removes a specific event-tag link
   */
  async unlinkEventFromTag(eventId: UUIDString, tagId: UUIDString): Promise<void> {
    const operation = 'unlink-event-from-tag';

    if (!eventId || !tagId) {
      throw new ValidationError('Both event ID and tag ID are required', 'eventId, tagId');
    }

    try {
      await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('event_tags')
            .delete()
            .eq('event_id', eventId)
            .eq('tag_id', tagId)
        )
      );

      this.logger.info('Event unlinked from specific tag', {
        context: {
          eventId,
          tagId,
          operation,
        },
      });

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);

      this.logger.error('Failed to unlink event from tag', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          eventId,
          tagId,
          operation,
        },
      });

      throw error;
    }
  }
}

// =============================================================================
// Global Service Instance
// =============================================================================

let _eventTagsService: EventTagsDatabaseService | null = null;

/**
 * Gets the global event tags database service instance
 */
export function getEventTagsDatabaseService(): EventTagsDatabaseService {
  if (_eventTagsService === null) {
    _eventTagsService = new EventTagsDatabaseService();
  }
  return _eventTagsService;
}

// =============================================================================
// Export
// =============================================================================

export default {
  EventTagsDatabaseService,
  getEventTagsDatabaseService,
};
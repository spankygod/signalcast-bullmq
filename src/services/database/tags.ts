/**
 * Database operations for tags table
 * Provides CRUD operations for tags with proper handling
 */

import { PostgrestError } from '@supabase/supabase-js';
import { getDatabaseConnection, DatabaseQueryResult, executeDbOperation, asPostgrestPromise } from './connection';
import { getAdvancedTransactionManager, AdvancedTransactionManager } from './transaction-manager';
import { logger, createComponentLogger } from '../../utils/logger';
import { getSafeId, getSafeUpsertId, getSafePolymarketId, hasValidId, validateIds } from '../../utils/safe-id-access';
import { DatabaseTag, PolymarketTag, UUIDString, PaginationParams } from '../../types';
import { DatabaseError, ValidationError } from '../../types';
import {
  safeDate,
} from '../../utils/api-stability';
import { getEventTagsDatabaseService } from './event-tags';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface TagQueryOptions {
  pagination?: PaginationParams;
  includeEventCount?: boolean;
}

export interface TagUpsertResult {
  success: boolean;
  tagId?: string;
  polymarketTagId?: string;
  created: boolean;
  updated: boolean;
  error?: string;
}

export interface TagBatchResult {
  total: number;
  successful: number;
  failed: number;
  errors: Array<{ polymarketTagId: string; error: string }>;
}

// =============================================================================
// Tags Database Service
// =============================================================================

export class TagsDatabaseService {
  private db = getDatabaseConnection();
  private transactionManager = getAdvancedTransactionManager();
  private logger = createComponentLogger('tags-database');

  /**
   * Upserts a tag into the database (create or update)
   * Uses the polymarket_id as the unique identifier
   */
  async upsertTag(polymarketTag: PolymarketTag): Promise<TagUpsertResult> {
    const operation = 'upsert-tag';

    // Validate input
    if (!polymarketTag) {
      return {
        success: false,
        tagId: '',
        created: false,
        updated: false,
        error: 'PolymarketTag is null or undefined'
      };
    }

    if (!hasValidId(polymarketTag)) {
      return {
        success: false,
        tagId: '',
        created: false,
        updated: false,
        error: 'PolymarketTag.id is required'
      };
    }

    if (!polymarketTag.label) {
      return {
        success: false,
        tagId: '',
        created: false,
        updated: false,
        error: 'PolymarketTag.label is required'
      };
    }

    const polymarketTagId = getSafePolymarketId(polymarketTag);

    // Debug: Log polymarketTag details to identify the issue
    this.logger.debug('Tag upsert validation', {
      context: {
        operation,
        polymarketTag: JSON.stringify(polymarketTag),
        polymarketTagId,
        polymarketTagIdType: typeof polymarketTagId,
        tagLabel: polymarketTag.label,
        polymarketTagKeys: Object.keys(polymarketTag),
        hasId: 'id' in polymarketTag,
        idValue: polymarketTag.id,
        idType: typeof polymarketTag.id,
      },
    });

    if (!polymarketTagId || polymarketTagId === undefined || polymarketTagId === null || polymarketTagId === '') {
      this.logger.error('polymarketTagId validation failed', {
        context: {
          operation,
          polymarketTag: JSON.stringify(polymarketTag),
          polymarketTagId,
          idType: typeof polymarketTag.id,
        },
      });
      return {
        success: false,
        tagId: '',
        created: false,
        updated: false,
        error: 'PolymarketTag.id is required and valid'
      };
    }

    try {
      // Create lock key for tag to prevent concurrent upserts
      const lockKeys = AdvancedTransactionManager.createLockKeys([], [`tag-${polymarketTagId}`]);

      // Convert Polymarket tag to database format
      const tagData = this.convertPolymarketTagToDatabase(polymarketTag);

      // Execute within managed transaction with proper locking
      const result = await this.transactionManager.executeWithTransaction(
        [
          // Check if tag exists
          async () => {
            const existingResult = await executeDbOperation('check-existing-tag', () =>
              asPostgrestPromise(
                this.db.getClient()
                  .from('tags')
                  .select('id')
                  .eq('polymarket_id', polymarketTagId)
                  .maybeSingle()
              )
            );
            return existingResult;
          },
          // Perform the upsert
          async () => {
            return await executeDbOperation(operation, () =>
              asPostgrestPromise(
                this.db.getClient()
                  .from('tags')
                  .upsert(tagData, {
                    onConflict: 'polymarket_id',
                    ignoreDuplicates: false,
                  })
                  .select('id, polymarket_id')
                  .single()
              )
            );
          },
        ],
        lockKeys,
        {
          isolationLevel: 'READ_COMMITTED',
          lockTimeout: 30000, // 30 seconds
          retryOnDeadlock: true,
          maxRetries: 3,
          backoffMultiplier: 1000,
          priority: 1,
        }
      );

      // Extract results from operations
      const existingTag = result[0];
      const upsertResult = result[1];
      const created = existingTag === null;

      this.logger.info(`Tag ${created ? 'created' : 'updated'} with transaction coordination`, {
        context: {
          polymarketTagId,
          label: polymarketTag.label,
          tagId: getSafeUpsertId(upsertResult),
          operation: created ? 'create' : 'update',
          lockKeys,
        },
      });

      return {
        success: true,
        tagId: getSafeUpsertId(upsertResult),
        polymarketTagId: upsertResult?.polymarket_id || polymarketTagId,
        created,
        updated: !created,
      };

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);

      this.logger.error('Failed to upsert tag with transaction coordination', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          polymarketTagId,
          label: polymarketTag.label,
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
   * Upserts multiple tags in a batch with transaction coordination
   */
  async upsertTagsBatch(polymarketTags: PolymarketTag[]): Promise<TagBatchResult> {
    const operation = 'upsert-tags-batch';

    if (polymarketTags.length === 0) {
      return { total: 0, successful: 0, failed: 0, errors: [] };
    }

    this.logger.info(`Starting batch upsert of ${polymarketTags.length} tags with transaction coordination`, {
      context: {
        batchSize: polymarketTags.length,
        operation,
      },
    });

    const results: TagUpsertResult[] = [];
    const errors: Array<{ polymarketTagId: string; error: string }> = [];

    // Create lock keys for all tags (with validation)
    const { valid: validTags, invalid: invalidTags } = validateIds(polymarketTags);

    // Add errors for invalid tags upfront
    invalidTags.forEach(tag => {
      const error = {
        polymarketTagId: getSafeId(tag, 'unknown'),
        error: !tag ? 'Tag is null or undefined' : 'Tag.id is required'
      };
      errors.push(error);
      results.push({
        success: false,
        error: error.error,
        created: false,
        updated: false,
      });
    });

    const tagIds = validTags.map(tag => getSafeId(tag));
    const lockKeys = AdvancedTransactionManager.createLockKeys([], tagIds.map(id => `tag-${id}`));

    try {
      // Process tags in smaller concurrent batches with proper transaction coordination
      const concurrency = 10; // Process up to 10 tags concurrently
      const tagOperations = validTags.map(tag =>
        async () => this.upsertTag(tag)
      );

      const batchResults = await this.transactionManager.executeConcurrently(
        tagOperations,
        lockKeys,
        concurrency,
        {
          isolationLevel: 'READ_COMMITTED',
          lockTimeout: 60000, // 60 seconds for batch operations
          retryOnDeadlock: true,
          maxRetries: 3,
          backoffMultiplier: 2000,
          priority: 2, // Higher priority for batch operations
        }
      );

      results.push(...(batchResults as any));

    } catch (error) {
      this.logger.error('Batch tag upsert failed with transaction coordination', error instanceof Error ? error : new Error(String(error)), {
        context: {
          batchSize: polymarketTags.length,
          lockKeys,
        },
      });

      // Fall back to individual processing with additional error handling
      for (const tag of validTags) {
        try {
          const result = await this.upsertTag(tag);
          results.push(result);

          if (!result.success) {
            errors.push({
              polymarketTagId: getSafeId(tag),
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
            polymarketTagId: getSafeId(tag),
            error: errorMessage,
          });
        }
      }
    }

    const successful = results.filter(r => r.success).length;
    const failed = results.filter(r => !r.success).length;

    this.logger.info(`Batch tag upsert completed with transaction coordination`, {
      context: {
        total: polymarketTags.length,
        successful,
        failed,
        errorRate: failed / polymarketTags.length,
        operation,
        lockKeys,
      },
    });

    return {
      total: polymarketTags.length,
      successful,
      failed,
      errors,
    };
  }

  /**
   * Gets a tag by database ID
   */
  async getTagById(tagId: string): Promise<DatabaseTag | null> {
    const operation = 'get-tag-by-id';

    try {
      const result = await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('tags')
            .select('*')
            .eq('id', tagId)
            .maybeSingle()
        )
      );

      return result;

    } catch (error) {
      this.logger.error('Failed to get tag by ID', error instanceof Error ? error : new Error(String(error)), {
        context: {
          tagId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets a tag by Polymarket tag ID
   */
  async getTagByPolymarketId(polymarketTagId: string): Promise<DatabaseTag | null> {
    const operation = 'get-tag-by-polymarket-id';

    try {
      const result = await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('tags')
            .select('*')
            .eq('polymarket_id', polymarketTagId)
            .maybeSingle()
        )
      );

      return result;

    } catch (error) {
      this.logger.error('Failed to get tag by Polymarket ID', error instanceof Error ? error : new Error(String(error)), {
        context: {
          polymarketTagId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets a tag by slug
   */
  async getTagBySlug(slug: string): Promise<DatabaseTag | null> {
    const operation = 'get-tag-by-slug';

    try {
      const result = await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('tags')
            .select('*')
            .eq('slug', slug)
            .maybeSingle()
        )
      );

      return result;

    } catch (error) {
      this.logger.error('Failed to get tag by slug', error instanceof Error ? error : new Error(String(error)), {
        context: {
          slug,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Lists tags with optional pagination
   */
  async listTags(options: TagQueryOptions = {}): Promise<{ tags: DatabaseTag[]; total: number }> {
    const operation = 'list-tags';

    try {
      let query = this.db.getClient().from('tags').select('*', { count: 'exact' });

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
          const order = pagination.sortOrder || 'asc';
          query = query.order(pagination.sortBy, { ascending: order === 'asc' });
        } else {
          // Default sorting by label
          query = query.order('label', { ascending: true });
        }
      } else {
        // Default sorting
        query = query.order('label', { ascending: true });
      }

      const result = await executeDbOperation(operation, () => asPostgrestPromise(query));

      return {
        tags: result.data || [],
        total: result.count || 0,
      };

    } catch (error) {
      this.logger.error('Failed to list tags', error instanceof Error ? error : new Error(String(error)), {
        context: {
          operation,
          options,
        },
      });

      throw error;
    }
  }

  /**
   * Searches tags by label
   */
  async searchTags(query: string, limit: number = 50): Promise<DatabaseTag[]> {
    const operation = 'search-tags';

    try {
      const result = await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('tags')
            .select('*')
            .ilike('label', `%${query}%`)
            .order('label', { ascending: true })
            .limit(limit)
        )
      );

      return result || [];

    } catch (error) {
      this.logger.error('Failed to search tags', error instanceof Error ? error : new Error(String(error)), {
        context: {
          query,
          limit,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Updates a tag
   */
  async updateTag(tagId: string, updates: Partial<Pick<DatabaseTag, 'label' | 'slug' | 'force_show'>>): Promise<void> {
    const operation = 'update-tag';

    try {
      const updateData = {
        ...updates,
        updated_at: new Date().toISOString(),
      };

      await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('tags')
            .update(updateData)
            .eq('id', tagId)
        )
      );

      this.logger.info('Tag updated', {
        context: {
          tagId,
          updates: Object.keys(updates),
          operation,
        },
      });

    } catch (error) {
      this.logger.error('Failed to update tag', error instanceof Error ? error : new Error(String(error)), {
        context: {
          tagId,
          updates,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Deletes a tag
   * Note: Due to FK constraints, this will fail if the tag is referenced by events
   */
  async deleteTag(tagId: string): Promise<void> {
    const operation = 'delete-tag';

    try {
      // First check if tag is referenced by any events (using event_tags join table)
      const eventTagsService = getEventTagsDatabaseService();

      const eventIds = await eventTagsService.getEventIdsForTag(tagId as UUIDString);

      if (eventIds.length > 0) {
        throw new ValidationError(`Cannot delete tag: referenced by ${eventIds.length} events`, 'tagId');
      }

      await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('tags')
            .delete()
            .eq('id', tagId)
        )
      );

      this.logger.info('Tag deleted', {
        context: {
          tagId,
          operation,
        },
      });

    } catch (error) {
      this.logger.error('Failed to delete tag', error instanceof Error ? error : new Error(String(error)), {
        context: {
          tagId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets popular tags (tags used by most events)
   */
  async getPopularTags(limit: number = 20): Promise<DatabaseTag[]> {
    const operation = 'get-popular-tags';

    try {
      const result = await executeDbOperation(operation, () =>
        asPostgrestPromise(
          this.db.getClient()
            .from('tags')
            .select('*')
            .order('updated_at', { ascending: false })
            .limit(limit)
        )
      );

      return result || [];

    } catch (error) {
      this.logger.error('Failed to get popular tags', error instanceof Error ? error : new Error(String(error)), {
        context: {
          limit,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Converts a PolymarketTag to the database format
   */
  private convertPolymarketTagToDatabase(tag: PolymarketTag): Partial<DatabaseTag> {
    // Additional validation to prevent undefined access
    if (!tag) {
      this.logger.error('convertPolymarketTagToDatabase received null/undefined tag');
      throw new Error('Tag is null or undefined in convertPolymarketTagToDatabase');
    }

    if (!hasValidId(tag)) {
      this.logger.error('convertPolymarketTagToDatabase received tag without id', { tag });
      throw new Error('Tag.id is null or undefined in convertPolymarketTagToDatabase');
    }

    if (!tag.label) {
      this.logger.error('convertPolymarketTagToDatabase received tag without label', { tag });
      throw new Error('Tag.label is null or undefined in convertPolymarketTagToDatabase');
    }

    const tagData: Partial<DatabaseTag> = {
      polymarket_id: getSafeId(tag),
      label: tag.label,
      slug: tag.slug,
      force_show: tag.forceShow,
      updated_at: safeDate(tag.updatedAt),
    };

    return tagData;
  }
}

// =============================================================================
// Global Service Instance
// =============================================================================

let _tagsService: TagsDatabaseService | null = null;

/**
 * Gets the global tags database service instance
 */
export function getTagsDatabaseService(): TagsDatabaseService {
  if (_tagsService === null) {
    _tagsService = new TagsDatabaseService();
  }
  return _tagsService;
}

// =============================================================================
// Export
// =============================================================================

export default {
  TagsDatabaseService,
  getTagsDatabaseService,
};
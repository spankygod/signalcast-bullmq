/**
 * Database operations for semantic_groups table (Vector embedding support for AI/ML classification)
 * Provides complete CRUD operations with vector similarity search and OpenAI integration
 */

import { PostgrestError } from '@supabase/supabase-js';
import { getDatabaseConnection, DatabaseQueryResult, executeDbOperation } from './connection';
import { logger, createComponentLogger } from '../../utils/logger';
import { DatabaseSemanticGroup, DatabaseEventGroupLink, UUIDString, PaginationParams } from '../../types';
import { DatabaseError, ValidationError } from '../../types';
import {
  safeNumber,
  safeString,
  safeDate,
  safeBoolean,
  validateConfidenceScore,
  sanitizeString,
  isValidUUID,
  processBatch,
} from '../../utils/api-stability';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface SemanticGroupQueryOptions {
  includeEventCount?: boolean;
  includeEmbedding?: boolean;
  pagination?: PaginationParams;
  activeOnly?: boolean;
}

export interface SemanticGroupUpsertResult {
  success: boolean;
  groupId?: string;
  created: boolean;
  updated: boolean;
  error?: string;
}

export interface SemanticSimilaritySearch {
  embedding: number[];
  threshold?: number; // 0.0 to 1.0
  limit?: number;
  includeEventCount?: boolean;
}

export interface SemanticGroupCreationData {
  name: string;
  embedding: number[];
  embedding_model?: string;
  description?: string;
  category?: string;
  confidence_threshold?: number;
  is_active?: boolean;
}

export interface EventGroupLinkCreationData {
  event_id: UUIDString;
  group_id: UUIDString;
  confidence: number;
  match_reason?: string;
  embedding_similarity?: number;
  manual_override?: boolean;
  created_by?: string;
  verified?: boolean;
  notes?: string;
}

export interface GroupingAnalysis {
  totalGroups: number;
  activeGroups: number;
  totalLinks: number;
  verifiedLinks: number;
  avgConfidence: number;
  topGroups: Array<{
    id: string;
    name: string;
    eventCount: number;
    avgConfidence: number;
  }>;
}

// =============================================================================
// Semantic Groups Database Service
// =============================================================================

export class SemanticGroupsDatabaseService {
  private db = getDatabaseConnection();
  private logger = createComponentLogger('semantic-groups-database');

  /**
   * Creates or updates a semantic group with vector embedding
   */
  async upsertSemanticGroup(groupData: SemanticGroupCreationData): Promise<SemanticGroupUpsertResult> {
    const operation = 'upsert-semantic-group';

    try {
      // Validate required fields
      if (!groupData.name || groupData.name.trim().length === 0) {
        throw new ValidationError('Group name is required', 'name');
      }

      if (!groupData.embedding || !Array.isArray(groupData.embedding) || groupData.embedding.length === 0) {
        throw new ValidationError('Valid embedding array is required', 'embedding');
      }

      // Validate embedding dimension (should be 1536 for OpenAI)
      const expectedDimension = 1536;
      if (groupData.embedding.length !== expectedDimension) {
        throw new ValidationError(
          `Embedding must have exactly ${expectedDimension} dimensions, got ${groupData.embedding.length}`,
          'embedding'
        );
      }

      // Validate confidence threshold
      if (groupData.confidence_threshold !== undefined) {
        if (!validateConfidenceScore(groupData.confidence_threshold)) {
          throw new ValidationError('Confidence threshold must be between 0.0 and 1.0', 'confidence_threshold');
        }
      }

      const now = new Date().toISOString();
      const sanitizedData = {
        name: sanitizeString(groupData.name),
        embedding: groupData.embedding,
        embedding_model: groupData.embedding_model || 'text-embedding-ada-002',
        description: groupData.description ? sanitizeString(groupData.description) : null,
        category: groupData.category ? sanitizeString(groupData.category) : null,
        confidence_threshold: groupData.confidence_threshold || 0.7,
        is_active: groupData.is_active !== undefined ? groupData.is_active : true,
        updated_at: now,
      };

      // Check if group with same name already exists
      const existingGroup = await this.getGroupByName(groupData.name);
      const created = existingGroup === null;

      const result = await executeDbOperation(operation, () =>
        this.db.getClient().from('semantic_groups').upsert(sanitizedData, {
          onConflict: 'name',
          ignoreDuplicates: false,
        }).select('id').single()
      );

      this.logger.info(`Semantic group ${created ? 'created' : 'updated'}`, {
        context: {
          groupName: groupData.name,
          groupId: result.id,
          operation: created ? 'create' : 'update',
          embeddingModel: sanitizedData.embedding_model,
        },
      });

      return {
        success: true,
        groupId: result.id,
        created,
        updated: !created,
      };

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);

      this.logger.error('Failed to upsert semantic group', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          groupName: groupData.name,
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
   * Performs vector similarity search to find similar semantic groups
   */
  async findSimilarGroups(searchParams: SemanticSimilaritySearch): Promise<Array<DatabaseSemanticGroup & { similarity?: number; event_count?: number }>> {
    const operation = 'vector-similarity-search';

    try {
      const { embedding, threshold = 0.7, limit = 10, includeEventCount = false } = searchParams;

      if (!Array.isArray(embedding) || embedding.length === 0) {
        throw new ValidationError('Valid embedding array is required for similarity search', 'embedding');
      }

      // Use PostgreSQL's vector extension for similarity search
      let query = this.db.getClient()
        .from('semantic_groups')
        .select('*, 1 - (embedding <=> $1) as similarity', { count: false })
        .eq('is_active', true)
        .gte('similarity', threshold)
        .order('similarity', { ascending: false })
        .limit(limit);

      // If we need event counts, we'll need to join with event_group_links
      if (includeEventCount) {
        query = this.db.getClient()
          .from('semantic_groups')
          .select(`
            *,
            event_group_links(count),
            1 - (embedding <=> $1) as similarity
          `, { count: false })
          .eq('is_active', true)
          .gte('similarity', threshold)
          .order('similarity', { ascending: false })
          .limit(limit);
      }

      const result = await executeDbOperation(operation, () => query);

      // Transform results to include event_count if available
      const transformedResults = result.map((group: any) => ({
        ...group,
        event_count: group.event_group_links?.[0]?.count || 0,
        similarity: group.similarity,
      }));

      this.logger.debug(`Vector similarity search completed`, {
        context: {
          resultCount: transformedResults.length,
          threshold,
          limit,
          operation,
        },
      });

      return transformedResults;

    } catch (error) {
      this.logger.error('Vector similarity search failed', error instanceof Error ? error : new Error(String(error)), {
        context: {
          operation,
          searchParams: {
            threshold: searchParams.threshold,
            limit: searchParams.limit,
            embeddingLength: searchParams.embedding?.length,
          },
        },
      });

      throw error;
    }
  }

  /**
   * Creates a link between an event and a semantic group
   */
  async createEventGroupLink(linkData: EventGroupLinkCreationData): Promise<{ success: boolean; linkId?: string; error?: string }> {
    const operation = 'create-event-group-link';

    try {
      // Validate required fields
      if (!isValidUUID(linkData.event_id)) {
        throw new ValidationError('Valid event ID is required', 'event_id');
      }

      if (!isValidUUID(linkData.group_id)) {
        throw new ValidationError('Valid group ID is required', 'group_id');
      }

      if (!validateConfidenceScore(linkData.confidence)) {
        throw new ValidationError('Confidence must be between 0.0 and 1.0', 'confidence');
      }

      const now = new Date().toISOString();

      const linkRecord = {
        event_id: linkData.event_id,
        group_id: linkData.group_id,
        confidence: safeNumber(linkData.confidence, 0),
        match_reason: linkData.match_reason ? sanitizeString(linkData.match_reason) : null,
        embedding_similarity: linkData.embedding_similarity ? safeNumber(linkData.embedding_similarity, null) : null,
        manual_override: safeBoolean(linkData.manual_override, false),
        created_by: linkData.created_by || null,
        verified: safeBoolean(linkData.verified, false),
        notes: linkData.notes ? sanitizeString(linkData.notes) : null,
        created_at: now,
        updated_at: now,
      };

      // Check if link already exists
      const existingLink = await this.getEventGroupLink(linkData.event_id, linkData.group_id);
      if (existingLink) {
        return {
          success: false,
          error: 'Event-group link already exists',
        };
      }

      const result = await executeDbOperation(operation, () =>
        this.db.getClient().from('event_group_links').insert(linkRecord).select('id').single()
      );

      this.logger.info('Event-group link created', {
        context: {
          eventId: linkData.event_id,
          groupId: linkData.group_id,
          confidence: linkData.confidence,
          manualOverride: linkData.manual_override,
          linkId: result.id,
        },
      });

      return {
        success: true,
        linkId: result.id,
      };

    } catch (error) {
      const errorMessage = error instanceof Error ? error.message : String(error);

      this.logger.error('Failed to create event-group link', error instanceof Error ? error : new Error(errorMessage), {
        context: {
          eventId: linkData.event_id,
          groupId: linkData.group_id,
          operation,
        },
      });

      return {
        success: false,
        error: errorMessage,
      };
    }
  }

  /**
   * Gets groups for a specific event
   */
  async getGroupsForEvent(eventId: string): Promise<Array<DatabaseEventGroupLink & { semantic_group: DatabaseSemanticGroup }>> {
    const operation = 'get-groups-for-event';

    try {
      if (!isValidUUID(eventId)) {
        throw new ValidationError('Valid event ID is required', 'eventId');
      }

      const result = await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('event_group_links')
          .select(`
            *,
            semantic_group:semantic_groups(*)
          `)
          .eq('event_id', eventId)
          .order('confidence', { ascending: false })
      );

      return result || [];

    } catch (error) {
      this.logger.error('Failed to get groups for event', error instanceof Error ? error : new Error(String(error)), {
        context: {
          eventId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets events for a specific group
   */
  async getEventsForGroup(groupId: string, pagination?: PaginationParams): Promise<{ events: DatabaseEventGroupLink[]; total: number }> {
    const operation = 'get-events-for-group';

    try {
      if (!isValidUUID(groupId)) {
        throw new ValidationError('Valid group ID is required', 'groupId');
      }

      let query = this.db.getClient()
        .from('event_group_links')
        .select('*', { count: 'exact' })
        .eq('group_id', groupId);

      // Apply pagination
      if (pagination) {
        if (pagination.limit > 0) {
          query = query.limit(pagination.limit);
        }
        if (pagination.offset > 0) {
          query = query.offset(pagination.offset);
        }
        // Default sorting by confidence (highest first)
        query = query.order('confidence', { ascending: false });
      } else {
        query = query.order('confidence', { ascending: false });
      }

      const result = await executeDbOperation(operation, () => query);

      return {
        events: result.data || [],
        total: result.count || 0,
      };

    } catch (error) {
      this.logger.error('Failed to get events for group', error instanceof Error ? error : new Error(String(error)), {
        context: {
          groupId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Lists semantic groups with optional filtering
   */
  async listSemanticGroups(options: SemanticGroupQueryOptions = {}): Promise<{ groups: DatabaseSemanticGroup[]; total: number }> {
    const operation = 'list-semantic-groups';

    try {
      let query = this.db.getClient().from('semantic_groups').select('*', { count: 'exact' });

      // Apply filters
      if (options.activeOnly) {
        query = query.eq('is_active', true);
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
          // Default sorting by created_at desc
          query = query.order('created_at', { ascending: false });
        }
      }

      // Select fields based on options
      const fieldsToSelect = options.includeEmbedding ? '*' : 'id, name, description, category, confidence_threshold, is_active, created_at, updated_at, event_count, last_used';

      const result = await executeDbOperation(operation, () => query.select(fieldsToSelect));

      return {
        groups: result.data || [],
        total: result.count || 0,
      };

    } catch (error) {
      this.logger.error('Failed to list semantic groups', error instanceof Error ? error : new Error(String(error)), {
        context: {
          operation,
          options,
        },
      });

      throw error;
    }
  }

  /**
   * Gets a semantic group by ID
   */
  async getSemanticGroupById(groupId: string, options: SemanticGroupQueryOptions = {}): Promise<DatabaseSemanticGroup | null> {
    const operation = 'get-semantic-group-by-id';

    try {
      if (!isValidUUID(groupId)) {
        throw new ValidationError('Valid group ID is required', 'groupId');
      }

      const fieldsToSelect = options.includeEmbedding ? '*' : 'id, name, description, category, confidence_threshold, is_active, created_at, updated_at, event_count, last_used';

      let query = this.db.getClient().from('semantic_groups').select(fieldsToSelect).eq('id', groupId);

      if (options.includeEventCount) {
        query = query.select(`
          *,
          event_group_links(count)
        `);
      }

      const result = await executeDbOperation(operation, () => query.single());

      return result;

    } catch (error) {
      if (error instanceof DatabaseError && error.message.includes('No rows returned')) {
        return null;
      }

      this.logger.error('Failed to get semantic group by ID', error instanceof Error ? error : new Error(String(error)), {
        context: {
          groupId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets a semantic group by name
   */
  async getGroupByName(name: string): Promise<DatabaseSemanticGroup | null> {
    const operation = 'get-group-by-name';

    try {
      const result = await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('semantic_groups')
          .select('id, name, description, category, confidence_threshold, is_active, created_at, updated_at')
          .eq('name', name.trim())
          .single()
      );

      return result;

    } catch (error) {
      if (error instanceof DatabaseError && error.message.includes('No rows returned')) {
        return null;
      }

      this.logger.error('Failed to get group by name', error instanceof Error ? error : new Error(String(error)), {
        context: {
          groupName: name,
          operation,
        },
      });

      return null;
    }
  }

  /**
   * Gets a specific event-group link
   */
  async getEventGroupLink(eventId: string, groupId: string): Promise<DatabaseEventGroupLink | null> {
    const operation = 'get-event-group-link';

    try {
      if (!isValidUUID(eventId) || !isValidUUID(groupId)) {
        return null;
      }

      const result = await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('event_group_links')
          .select('*')
          .eq('event_id', eventId)
          .eq('group_id', groupId)
          .single()
      );

      return result;

    } catch (error) {
      if (error instanceof DatabaseError && error.message.includes('No rows returned')) {
        return null;
      }

      this.logger.error('Failed to get event-group link', error instanceof Error ? error : new Error(String(error)), {
        context: {
          eventId,
          groupId,
          operation,
        },
      });

      return null;
    }
  }

  /**
   * Updates the verification status of an event-group link
   */
  async updateLinkVerification(linkId: string, verified: boolean, notes?: string): Promise<void> {
    const operation = 'update-link-verification';

    try {
      if (!isValidUUID(linkId)) {
        throw new ValidationError('Valid link ID is required', 'linkId');
      }

      const updateData = {
        verified: safeBoolean(verified, false),
        notes: notes ? sanitizeString(notes) : null,
        updated_at: new Date().toISOString(),
      };

      await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('event_group_links')
          .update(updateData)
          .eq('id', linkId)
      );

      this.logger.info('Link verification updated', {
        context: {
          linkId,
          verified,
          operation,
        },
      });

    } catch (error) {
      this.logger.error('Failed to update link verification', error instanceof Error ? error : new Error(String(error)), {
        context: {
          linkId,
          verified,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Deletes a semantic group (soft delete by setting is_active to false)
   */
  async deleteSemanticGroup(groupId: string): Promise<void> {
    const operation = 'delete-semantic-group';

    try {
      if (!isValidUUID(groupId)) {
        throw new ValidationError('Valid group ID is required', 'groupId');
      }

      await executeDbOperation(operation, () =>
        this.db.getClient()
          .from('semantic_groups')
          .update({ is_active: false, updated_at: new Date().toISOString() })
          .eq('id', groupId)
      );

      this.logger.info('Semantic group deactivated', {
        context: {
          groupId,
          operation,
        },
      });

    } catch (error) {
      this.logger.error('Failed to delete semantic group', error instanceof Error ? error : new Error(String(error)), {
        context: {
          groupId,
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Gets grouping analytics and statistics
   */
  async getGroupingAnalytics(): Promise<GroupingAnalysis> {
    const operation = 'get-grouping-analytics';

    try {
      const [totalGroupsResult, activeGroupsResult, totalLinksResult, verifiedLinksResult, avgConfidenceResult, topGroupsResult] = await Promise.all([
        executeDbOperation('count-total-groups', () =>
          this.db.getClient().from('semantic_groups').select('*', { count: 'exact', head: true })
        ),
        executeDbOperation('count-active-groups', () =>
          this.db.getClient().from('semantic_groups').select('*', { count: 'exact', head: true }).eq('is_active', true)
        ),
        executeDbOperation('count-total-links', () =>
          this.db.getClient().from('event_group_links').select('*', { count: 'exact', head: true })
        ),
        executeDbOperation('count-verified-links', () =>
          this.db.getClient().from('event_group_links').select('*', { count: 'exact', head: true }).eq('verified', true)
        ),
        executeDbOperation('get-avg-confidence', () =>
          this.db.getClient()
            .from('event_group_links')
            .select('confidence')
            .not('confidence', 'is', null)
        ),
        executeDbOperation('get-top-groups', () =>
          this.db.getClient()
            .from('semantic_groups')
            .select(`
              id,
              name,
              event_group_links(count),
              event_group_links!inner(confidence)
            `)
            .eq('is_active', true)
            .order('event_group_links(count)', { ascending: false })
            .limit(10)
        ),
      ]);

      // Calculate average confidence
      const avgConfidence = avgConfidenceResult?.length > 0
        ? avgConfidenceResult.reduce((sum, link) => sum + (link.confidence || 0), 0) / avgConfidenceResult.length
        : 0;

      // Process top groups
      const topGroups = topGroupsResult?.map((group: any) => ({
        id: group.id,
        name: group.name,
        eventCount: group.event_group_links?.[0]?.count || 0,
        avgConfidence: group.event_group_links?.reduce((sum: number, link: any) => sum + (link.confidence || 0), 0) / (group.event_group_links?.length || 1) || 0,
      })) || [];

      return {
        totalGroups: totalGroupsResult.count || 0,
        activeGroups: activeGroupsResult.count || 0,
        totalLinks: totalLinksResult.count || 0,
        verifiedLinks: verifiedLinksResult.count || 0,
        avgConfidence,
        topGroups,
      };

    } catch (error) {
      this.logger.error('Failed to get grouping analytics', error instanceof Error ? error : new Error(String(error)), {
        context: {
          operation,
        },
      });

      throw error;
    }
  }

  /**
   * Batch processes event-group links
   */
  async createEventGroupLinksBatch(linksData: EventGroupLinkCreationData[]): Promise<{
    total: number;
    successful: number;
    failed: number;
    errors: Array<{ index: number; error: string }>;
  }> {
    const operation = 'create-event-group-links-batch';

    if (linksData.length === 0) {
      return { total: 0, successful: 0, failed: 0, errors: [] };
    }

    this.logger.info(`Starting batch creation of ${linksData.length} event-group links`, {
      context: {
        batchSize: linksData.length,
        operation,
      },
    });

    const results = await processBatch(
      linksData,
      async (linkData, index) => {
        const result = await this.createEventGroupLink(linkData);
        return { success: result.success, data: result, error: result.error };
      },
      {
        batchSize: 50,
        maxConcurrency: 3,
        retryAttempts: 2,
        skipOnError: true,
      }
    );

    const successful = results.filter(r => r.success).length;
    const failed = results.filter(r => !r.success).length;
    const errors = results
      .map((result, index) => ({ index, error: result.error }))
      .filter(item => item.error);

    this.logger.info(`Batch link creation completed`, {
      context: {
        total: linksData.length,
        successful,
        failed,
        errorRate: failed / linksData.length,
        operation,
      },
    });

    return {
      total: linksData.length,
      successful,
      failed,
      errors,
    };
  }
}

// =============================================================================
// Global Service Instance
// =============================================================================

let _semanticGroupsService: SemanticGroupsDatabaseService | null = null;

/**
 * Gets the global semantic groups database service instance
 */
export function getSemanticGroupsDatabaseService(): SemanticGroupsDatabaseService {
  if (_semanticGroupsService === null) {
    _semanticGroupsService = new SemanticGroupsDatabaseService();
  }
  return _semanticGroupsService;
}

// =============================================================================
// Export
// =============================================================================

export default {
  SemanticGroupsDatabaseService,
  getSemanticGroupsDatabaseService,
};
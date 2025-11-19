/**
 * Safe ID access utilities to prevent "Cannot read properties of undefined (reading 'id')" errors
 * Provides consistent helper functions for safely accessing ID properties across the codebase
 */

import { Job } from 'bullmq';
import { logger } from './logger';

// =============================================================================
// Basic Safe ID Access Functions
// =============================================================================

/**
 * Safely gets ID from any object with optional fallback
 */
export function getSafeId(obj: any, fallback: string = 'unknown-id'): string {
  if (!obj || typeof obj !== 'object') {
    return fallback;
  }

  if (obj.id === undefined || obj.id === null) {
    return fallback;
  }

  return String(obj.id);
}

/**
 * Safely gets ID from BullMQ job object
 */
export function getSafeJobId(job: any, fallback: string = 'unknown-job'): string {
  if (!job || typeof job !== 'object') {
    return fallback;
  }

  return getSafeId(job, fallback);
}

/**
 * Safely gets nested ID from job.data.event or job.data.market
 */
export function getSafeJobDataId(job: any, type: 'event' | 'market', fallback: string = 'unknown'): string {
  if (!job || !job.data || typeof job.data !== 'object') {
    return fallback;
  }

  const data = job.data[type];
  return getSafeId(data, fallback);
}

/**
 * Safely gets polymarket ID from event/market objects
 */
export function getSafePolymarketId(obj: any, fallback: string = 'unknown-polymarket-id'): string {
  if (!obj || typeof obj !== 'object') {
    return fallback;
  }

  // Try different ID fields that might exist
  const idFields = ['id', 'polymarketId', 'polymarket_id', 'event_id', 'market_id'];

  for (const field of idFields) {
    if (obj[field] !== undefined && obj[field] !== null) {
      return String(obj[field]);
    }
  }

  return fallback;
}

/**
 * Safely gets database UUID from upsert results
 */
export function getSafeUpsertId(result: any, fallback: string = 'unknown-db-id'): string {
  if (!result || typeof result !== 'object') {
    return fallback;
  }

  // Try common ID fields in upsert results
  const idFields = ['id', 'eventId', 'marketId', 'tagId', 'outcomeId'];

  for (const field of idFields) {
    if (result[field] !== undefined && result[field] !== null) {
      return String(result[field]);
    }
  }

  return fallback;
}

// =============================================================================
// Type-Specific Safe Access Functions
// =============================================================================

/**
 * Safely gets event ID with proper validation
 */
export function getSafeEventId(event: any, fallback: string = 'unknown-event'): string {
  if (!event || typeof event !== 'object') {
    return fallback;
  }

  if (!event.id) {
    return fallback;
  }

  return String(event.id);
}

/**
 * Safely gets market ID with proper validation
 */
export function getSafeMarketId(market: any, fallback: string = 'unknown-market'): string {
  if (!market || typeof market !== 'object') {
    return fallback;
  }

  if (!market.id) {
    return fallback;
  }

  return String(market.id);
}

/**
 * Safely gets tag ID from various tag formats
 */
export function getSafeTagId(tag: any, fallback: string = 'unknown-tag'): string {
  if (!tag) {
    return fallback;
  }

  if (typeof tag === 'string') {
    return `tag-${tag}`;
  }

  if (typeof tag === 'object' && tag.id) {
    return String(tag.id);
  }

  return fallback;
}

/**
 * Safely gets message ID from WebSocket messages
 */
export function getSafeMessageId(message: any, fallback: string = 'unknown-message'): string {
  if (!message || typeof message !== 'object') {
    return fallback;
  }

  return getSafeId(message, fallback);
}

// =============================================================================
// Validation Functions
// =============================================================================

/**
 * Validates if an object has a valid ID
 */
export function hasValidId(obj: any): boolean {
  if (!obj || typeof obj !== 'object') {
    return false;
  }

  return obj.id !== undefined && obj.id !== null && obj.id !== '';
}

/**
 * Validates if an array of objects all have valid IDs
 */
export function validateIds(objects: any[]): { valid: any[]; invalid: any[] } {
  if (!Array.isArray(objects)) {
    return { valid: [], invalid: [] };
  }

  const valid = objects.filter(hasValidId);
  const invalid = objects.filter(obj => !hasValidId(obj));

  return { valid, invalid };
}

// =============================================================================
// Null-Safe Property Access
// =============================================================================

/**
 * Safely accesses nested properties with optional chaining fallback
 */
export function safeGet(obj: any, path: string, fallback: any = null): any {
  if (!obj || typeof obj !== 'object') {
    return fallback;
  }

  try {
    const keys = path.split('.');
    let current = obj;

    for (const key of keys) {
      if (current === null || current === undefined) {
        return fallback;
      }
      current = current[key];
    }

    return current !== undefined ? current : fallback;
  } catch {
    return fallback;
  }
}

/**
 * Safely gets nested ID property
 */
export function getSafeNestedId(obj: any, path: string, fallback: string = 'unknown-id'): string {
  const value = safeGet(obj, path);
  return value ? String(value) : fallback;
}

// =============================================================================
// Error Handling Helpers
// =============================================================================

/**
 * Creates a safe wrapper function that catches errors and returns fallback
 */
export function withSafeAccess<T>(
  fn: () => T,
  fallback: T,
  onError?: (error: any) => void
): T {
  try {
    const result = fn();
    return result !== undefined ? result : fallback;
  } catch (error) {
    if (onError) {
      onError(error);
    }
    return fallback;
  }
}

/**
 * Logs safe access errors consistently
 */
export function logSafeAccessError(
  context: string,
  error: any,
  obj: any,
  fallback: string = 'unknown'
): void {
  // Import logger dynamically to avoid circular dependencies
  import('./logger').then(({ logger }) => {
    logger.warn(`Safe access error in ${context}`, {
      context: {
        objectType: typeof obj,
        hasId: obj && typeof obj === 'object' && 'id' in obj,
        fallback,
        error: error instanceof Error ? error.message : String(error),
      },
    });
  }).catch(() => {
    // Silent fail if logger import fails
  });
}

// =============================================================================
// Export All Functions
// =============================================================================

export default {
  // Basic access
  getSafeId,
  getSafeJobId,
  getSafeJobDataId,
  getSafePolymarketId,
  getSafeUpsertId,

  // Type-specific
  getSafeEventId,
  getSafeMarketId,
  getSafeTagId,
  getSafeMessageId,

  // Validation
  hasValidId,
  validateIds,

  // Nested access
  safeGet,
  getSafeNestedId,

  // Error handling
  withSafeAccess,
  logSafeAccessError,
};
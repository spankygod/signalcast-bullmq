/**
 * Database Field Compatibility Filter
 * Filters out database fields that don't exist in the actual database schema
 * Prevents errors when trying to insert data with missing columns
 */

import { DatabaseEvent } from '../types';
import { logger } from './logger';

// List of fields that are known to cause issues in the database
// Updated after adding all missing columns to db_schema.sql
const PROBLEMATIC_FIELDS = [
  // JSON fields are now properly supported in the schema
  // No problematic fields currently identified
];

/**
 * Removes problematic fields from event data before database operations
 */
export function filterEventFields(eventData: Partial<DatabaseEvent>): Partial<DatabaseEvent> {
  // Validate input before proceeding
  if (!eventData || typeof eventData !== 'object') {
    logger.warn('Invalid event data provided to filterEventFields', { eventData });
    return {};
  }

  const filteredData = { ...eventData };
  let removedFields: string[] = [];

  for (const field of PROBLEMATIC_FIELDS) {
    if (field in filteredData) {
      removedFields.push(field);
      delete (filteredData as any)[field];
    }
  }

  if (removedFields.length > 0) {
    logger.debug('Filtered out problematic database fields', {
      context: {
        eventId: eventData?.id,
        removedFields,
        remainingFields: Object.keys(filteredData).length
      }
    });
  }

  return filteredData;
}

/**
 * Creates a safe event data object for database operations
 */
export function createSafeEventData(eventData: Partial<DatabaseEvent>): Partial<DatabaseEvent> {
  // Validate input before proceeding
  if (!eventData || typeof eventData !== 'object') {
    logger.warn('Invalid event data provided to createSafeEventData', { eventData });
    return {};
  }

  const filtered = filterEventFields(eventData);

  // Ensure all values are of the correct type and safe for database insertion
  const safeData: Record<string, any> = {};

  for (const [key, value] of Object.entries(filtered)) {
    if (value === undefined || value === null) {
      // Keep null values for optional fields
      safeData[key] = value;
    } else if (typeof value === 'string') {
      // Ensure string values are not too long
      safeData[key] = value.length > 1000 ? value.substring(0, 1000) : value;
    } else if (Array.isArray(value)) {
      // Ensure arrays are properly handled
      safeData[key] = value.length > 100 ? value.slice(0, 100) : value;
    } else if (typeof value === 'object' && value instanceof Date) {
      // Dates should be preserved
      safeData[key] = value;
    } else if (typeof value === 'number' && isFinite(value)) {
      // Numbers should be preserved (but check for infinity/NaN)
      safeData[key] = value;
    } else if (typeof value === 'boolean') {
      // Booleans should be preserved
      safeData[key] = value;
    } else {
      // Convert other types to strings or null
      safeData[key] = String(value);
    }
  }

  return safeData as Partial<DatabaseEvent>;
}

export default {
  filterEventFields,
  createSafeEventData,
  PROBLEMATIC_FIELDS
};
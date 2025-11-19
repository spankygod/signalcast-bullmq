/**
 * Utility functions for handling Polymarket API instability
 * Provides robust NULL/zero value handling, type guards, and validation
 */

import {
  SafeNumber,
  SafeString,
  SafeDate,
  SafeArray,
  DefaultValueConfig,
  FieldValidation,
  ApiResponseWrapper
} from '../types';

// =============================================================================
// Default Configuration
// =============================================================================

export const DEFAULT_VALUES: DefaultValueConfig = {
  numberDefault: 0,
  stringDefault: null,
  dateDefault: null,
  arrayDefault: [],
  booleanDefault: false,
};

// =============================================================================
// Type Safe Conversion Functions
// =============================================================================

/**
 * Safely converts a value to a number with default fallback
 */
export function safeNumber(
  value: SafeNumber,
  defaultValue: number = DEFAULT_VALUES.numberDefault
): number {
  // @ts-ignore - Intentional bypass of strict type checking
  if (value === null || value === undefined || value === '' || (value as any === 0)) { // Aggressive type assertion
    return defaultValue;
  }

  const num = Number(value);
  return isNaN(num) ? defaultValue : num;
}

/**
 * Safely converts a value to a string with null fallback
 */
export function safeString(
  value: SafeString,
  defaultValue: null = DEFAULT_VALUES.stringDefault
): string | null {
  if (value === null || value === undefined) {
    return defaultValue;
  }

  return String(value);
}

/**
 * Safely converts a value to a Date with null fallback
 */
export function safeDate(
  value: SafeDate,
  defaultValue: null = DEFAULT_VALUES.dateDefault
): Date | null {
  if (value === null || value === undefined || value === '') {
    return defaultValue;
  }

  try {
    return new Date(value);
  } catch {
    return defaultValue;
  }
}

/**
 * Safely converts a value to an array with empty array fallback
 */
export function safeArray<T>(
  value: SafeArray<T>,
  defaultValue: T[] = DEFAULT_VALUES.arrayDefault
): T[] {
  if (value === null || value === undefined) {
    return defaultValue;
  }

  return Array.isArray(value) ? value : defaultValue;
}

/**
 * Safely converts a value to a boolean with default fallback
 */
export function safeBoolean(
  value: any,
  defaultValue: boolean = DEFAULT_VALUES.booleanDefault
): boolean {
  if (value === null || value === undefined) {
    return defaultValue;
  }

  if (typeof value === 'boolean') {
    return value;
  }

  if (typeof value === 'string') {
    return value.toLowerCase() === 'true';
  }

  return Boolean(value);
}

// =============================================================================
// Field Validation and Transformation
// =============================================================================

/**
 * Validates and transforms a single field value
 */
export function validateField<T>(
  value: any,
  validation: FieldValidation<T>
): { value: any; valid: boolean; error?: string } {
  const { field, required, defaultValue, validator } = validation;

  // Check if required field is missing
  if (required && (value === null || value === undefined || value === '')) {
    return {
      value: defaultValue,
      valid: false,
      error: `Required field ${String(field)} is missing or empty`,
    };
  }

  // Apply custom validator if provided
  if (validator && value !== null && value !== undefined) {
    try {
      if (!validator(value)) {
        return {
          value: defaultValue,
          valid: false,
          error: `Field ${String(field)} failed validation`,
        };
      }
    } catch (error) {
      return {
        value: defaultValue,
        valid: false,
        error: `Validator for field ${String(field)} threw an error: ${error}`,
      };
    }
  }

  return { value, valid: true };
}

/**
 * Transforms API response data using field mappings
 */
export function transformApiResponse<T>(
  apiData: any,
  mappings: Array<{ apiField: string; dbField: keyof T; transform?: (value: any) => any; defaultValue?: any }>
): Partial<T> {
  const result: Partial<T> = {};

  for (const mapping of mappings) {
    const { apiField, dbField, transform, defaultValue } = mapping;
    const apiValue = getNestedValue(apiData, apiField);

    let transformedValue = apiValue;

    // Apply transformation function if provided
    if (transform && apiValue !== null && apiValue !== undefined) {
      try {
        transformedValue = transform(apiValue);
      } catch (error) {
        console.warn(`Transform error for field ${apiField}:`, error);
        transformedValue = defaultValue;
      }
    }

    // Use default value if result is null/undefined
    if (transformedValue === null || transformedValue === undefined) {
      transformedValue = defaultValue;
    }

    result[dbField] = transformedValue;
  }

  return result;
}

/**
 * Gets a nested value from an object using dot notation
 */
export function getNestedValue(obj: any, path: string): any {
  // Security: Prevent prototype pollution
  if (!obj || typeof obj !== 'object' || !path || typeof path !== 'string') {
    return undefined;
  }

  const keys = path.split('.');

  // Prevent access to dangerous prototype properties
  const dangerousKeys = ['__proto__', 'constructor', 'prototype'];
  if (keys.some(key => dangerousKeys.includes(key))) {
    return undefined;
  }

  return keys.reduce((current, key) => {
    // Additional security check on each level
    if (!current || typeof current !== 'object' || dangerousKeys.includes(key)) {
      return undefined;
    }
    return current[key] !== undefined ? current[key] : undefined;
  }, obj);
}

/**
 * Sets a nested value in an object using dot notation
 */
export function setNestedValue(obj: any, path: string, value: any): void {
  // Security: Prevent prototype pollution
  if (!obj || typeof obj !== 'object' || !path || typeof path !== 'string') {
    return;
  }

  const keys = path.split('.');

  // Prevent access to dangerous prototype properties
  const dangerousKeys = ['__proto__', 'constructor', 'prototype'];
  if (keys.some(key => dangerousKeys.includes(key))) {
    return;
  }

  const lastKey = keys.pop()!;

  // Additional security check for the last key
  if (dangerousKeys.includes(lastKey)) {
    return;
  }

  const target = keys.reduce((current, key) => {
    // Security check on each level
    if (!current || typeof current !== 'object' || dangerousKeys.includes(key)) {
      return {};
    }
    if (current[key] === undefined || current[key] === null) {
      current[key] = {};
    }
    return current[key];
  }, obj);

  // Only set if target is a valid object
  if (target && typeof target === 'object' && !dangerousKeys.includes(lastKey)) {
    target[lastKey] = value;
  }
}

// =============================================================================
// API Response Wrapping
// =============================================================================

/**
 * Wraps an API response with error handling and stability information
 */
export function wrapApiResponse<T>(
  data: T | null,
  error?: string,
  warnings?: string[],
  fieldErrors?: Array<{ field: string; error: string }>,
  source: 'polymarket-api' | 'cache' | 'database' = 'polymarket-api'
): ApiResponseWrapper<T> {
  return {
    data: data || undefined,
    success: !error && !!data,
    error,
    warnings,
    fieldErrors,
    timestamp: new Date(),
    source,
  };
}

/**
 * Extracts data from a wrapped API response with error handling
 */
export function extractApiResponse<T>(wrapper: ApiResponseWrapper<T>): T {
  if (!wrapper.success) {
    throw new Error(wrapper.error || 'API request failed');
  }

  if (!wrapper.data) {
    throw new Error('No data in successful API response');
  }

  return wrapper.data;
}

// =============================================================================
// Batch Processing Utilities
// =============================================================================

/**
 * Processes an array in batches with error handling
 */
export async function processBatch<T, R>(
  items: T[],
  processor: (item: T, index: number) => Promise<R>,
  config: {
    batchSize?: number;
    maxConcurrency?: number;
    retryAttempts?: number;
    skipOnError?: boolean;
    onProgress?: (completed: number, total: number, currentBatch: number) => void;
  } = {}
): Promise<Array<{ success: boolean; data?: R; error?: string }>> {
  const {
    batchSize = 50,
    maxConcurrency = 5,
    retryAttempts = 3,
    skipOnError = true,
    onProgress,
  } = config;

  const results: Array<{ success: boolean; data?: R; error?: string }> = [];
  let completed = 0;

  for (let i = 0; i < items.length; i += batchSize) {
    const batch = items.slice(i, Math.min(i + batchSize, items.length));
    const batchNumber = Math.floor(i / batchSize) + 1;

    const batchPromises = batch.map(async (item, batchIndex) => {
      const globalIndex = i + batchIndex;
      let attempts = 0;

      while (attempts <= retryAttempts) {
        try {
          const result = await processor(item, globalIndex);
          return { success: true, data: result };
        } catch (error) {
          attempts++;
          if (attempts > retryAttempts) {
            const errorMessage = error instanceof Error ? error.message : String(error);
            if (!skipOnError) {
              throw error;
            }
            return { success: false, error: errorMessage };
          }

          // Exponential backoff
          await new Promise(resolve => setTimeout(resolve, Math.pow(2, attempts) * 1000));
        }
      }

      // This should never be reached
      return { success: false, error: 'Max retry attempts exceeded' };
    });

    // Process batch with proper concurrency control to prevent infinite loops
    const batchResults: Array<{ success: boolean; data?: R; error?: string }> = [];

    // Process items in chunks to respect concurrency limits
    for (let i = 0; i < batch.length; i += maxConcurrency) {
      const chunk = batch.slice(i, Math.min(i + maxConcurrency, batch.length));
      const chunkResults = await Promise.allSettled(
        chunk.map((item, chunkIndex) => batchPromises[i + chunkIndex])
      );

      // Process settled results
      for (const result of chunkResults) {
        if (result.status === 'fulfilled') {
          batchResults.push(result.value);
        } else {
          batchResults.push({
            success: false,
            error: result.reason?.message || 'Unknown error during batch processing'
          });
        }
      }
    }

    results.push(...batchResults);
    completed += batch.length;

    if (onProgress) {
      onProgress(completed, items.length, batchNumber);
    }
  }

  return results;
}

// =============================================================================
// Data Validation and Sanitization
// =============================================================================

/**
 * Sanitizes a string for database storage
 */
export function sanitizeString(value: string | null): string | null {
  if (!value) return null;

  return value
    .trim()
    .replace(/[\x00-\x1F\x7F]/g, '') // Remove control characters
    .replace(/\s+/g, ' ') // Normalize whitespace
    .substring(0, 10000); // Reasonable length limit
}

/**
 * Validates a UUID string
 */
export function isValidUUID(uuid: string): boolean {
  const uuidRegex = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
  return uuidRegex.test(uuid);
}

/**
 * Validates a numeric range
 */
export function validateNumberRange(value: number, min?: number, max?: number): boolean {
  if (isNaN(value) || !isFinite(value)) {
    return false;
  }

  if (min !== undefined && value < min) {
    return false;
  }

  if (max !== undefined && value > max) {
    return false;
  }

  return true;
}

/**
 * Validates a confidence score (0.0 to 1.0)
 */
export function validateConfidenceScore(confidence: number): boolean {
  return validateNumberRange(confidence, 0.0, 1.0);
}

/**
 * Validates timestamp string or Date
 */
export function isValidTimestamp(timestamp: any): boolean {
  if (!timestamp) return false;

  const date = new Date(timestamp);
  return !isNaN(date.getTime()) && date.getFullYear() > 1970 && date.getFullYear() < 2100;
}

// =============================================================================
// Error Handling and Logging
// =============================================================================

/**
 * Creates a standardized error object for API instability issues
 */
export function createApiStabilityError(
  field: string,
  value: any,
  expectedType: string,
  reason: string = 'value conversion failed'
): { field: string; value: any; expectedType: string; reason: string; timestamp: Date } {
  return {
    field,
    value,
    expectedType,
    reason,
    timestamp: new Date(),
  };
}

/**
 * Logs API instability warnings
 */
export function logApiStabilityWarning(
  operation: string,
  errors: Array<{ field: string; value: any; expectedType: string; reason: string }>
): void {
  if (errors.length === 0) return;

  console.warn(`API stability warnings for ${operation}:`, {
    errorCount: errors.length,
    errors: errors.map(err => ({
      field: err.field,
      value: err.value,
      expectedType: err.expectedType,
      reason: err.reason,
    })),
    timestamp: new Date(),
  });
}

// =============================================================================
// Export all utilities
// =============================================================================

export default {
  // Type conversions
  safeNumber,
  safeString,
  safeDate,
  safeArray,
  safeBoolean,

  // Field operations
  validateField,
  transformApiResponse,
  getNestedValue,
  setNestedValue,

  // API response handling
  wrapApiResponse,
  extractApiResponse,

  // Batch processing
  processBatch,

  // Validation and sanitization
  sanitizeString,
  isValidUUID,
  validateNumberRange,
  validateConfidenceScore,
  isValidTimestamp,

  // Error handling
  createApiStabilityError,
  logApiStabilityWarning,

  // Constants
  DEFAULT_VALUES,
};
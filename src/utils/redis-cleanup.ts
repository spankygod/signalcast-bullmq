/**
 * Production-ready Redis cleanup utilities with non-blocking operations
 * Replaces blocking KEYS commands with efficient cursor-based SCAN operations
 * Implements batch processing, progress tracking, and proper error handling
 */

import Redis from 'ioredis';
import { logger } from './logger';
import { PooledRedisClient } from '../config/redis';
import { IngestionError } from '../types';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface CleanupOptions {
  batchSize?: number;
  maxConcurrency?: number;
  progressCallback?: (progress: CleanupProgress) => void;
  signal?: AbortSignal;
  timeoutMs?: number;
  dryRun?: boolean;
}

export interface CleanupProgress {
  totalScanned: number;
  totalProcessed: number;
  totalDeleted: number;
  totalErrors: number;
  currentBatch: number;
  totalBatches: number;
  cursor: string;
  isComplete: boolean;
  elapsedTimeMs: number;
  estimatedTimeRemainingMs: number;
}

export interface CleanupResult {
  deletedCount: number;
  errorCount: number;
  totalScanned: number;
  totalProcessed: number;
  elapsedTimeMs: number;
  errors: Array<{
    key: string;
    error: string;
  }>;
}

export interface ScanOptions {
  pattern?: string;
  count?: number;
  type?: string;
  match?: (key: string, ttl?: number, type?: string) => boolean;
}

export interface KeyInfo {
  key: string;
  ttl?: number;
  type?: string;
  size?: number;
  lastAccessed?: number;
}

// =============================================================================
// Redis Cleanup Manager
// =============================================================================

export class RedisCleanupManager {
  private redis: Redis | PooledRedisClient;
  private defaultOptions: Required<CleanupOptions>;

  constructor(redis: Redis | PooledRedisClient, options: CleanupOptions = {}) {
    this.redis = redis;
    this.defaultOptions = {
      batchSize: options.batchSize || 100,
      maxConcurrency: options.maxConcurrency || 5,
      progressCallback: options.progressCallback || (() => {}),
      signal: options.signal || new AbortController().signal,
      timeoutMs: options.timeoutMs || 300000, // 5 minutes default
      dryRun: options.dryRun || false,
    };
  }

  /**
   * Cleans up idempotency records using non-blocking SCAN operations
   */
  async cleanupIdempotencyRecords(
    keyPrefix: string,
    ttlSeconds: number,
    options: CleanupOptions = {}
  ): Promise<CleanupResult> {
    const opts = { ...this.defaultOptions, ...options };
    const startTime = Date.now();

    logger.info('Starting idempotency record cleanup', {
      keyPrefix,
      ttlSeconds,
      batchSize: opts.batchSize,
      dryRun: opts.dryRun,
    });

    const pattern = `${keyPrefix}*`;
    const scanOptions: ScanOptions = {
      pattern,
      count: opts.batchSize,
      match: (key: string, ttl?: number) => {
        // Skip lock keys
        if (key.includes(':lock:')) {
          return false;
        }

        // Only process keys without TTL or with expired TTL
        if (ttl === -1) {
          return true; // No TTL - should have one
        }

        return ttl !== undefined && ttl <= 0;
      },
    };

    const result = await this.scanAndClean(
      scanOptions,
      async (keyInfo: KeyInfo) => {
        if (opts.dryRun) {
          logger.debug('Dry run: would delete key', { key: keyInfo.key });
          return true;
        }

        try {
          // Verify the key is actually an idempotency record and is expired
          const value = await this.redis.get(keyInfo.key);
          if (!value) {
            return true; // Key already expired
          }

          const record = JSON.parse(value);
          const now = Date.now();
          const ageSeconds = (now - record.updatedAt) / 1000;

          // Only delete records older than TTL and in completed/failed status
          if (ageSeconds > ttlSeconds &&
              (record.status === 'completed' || record.status === 'failed')) {
            await this.redis.del(keyInfo.key);
            logger.debug('Deleted expired idempotency record', {
              key: keyInfo.key,
              status: record.status,
              ageSeconds,
            });
            return true;
          }

          return false;
        } catch (error) {
          logger.warn('Failed to process idempotency record', {
            error: error instanceof Error ? error : new Error(String(error)),
            key: keyInfo.key,
          });
          throw error;
        }
      },
      opts
    );

    const elapsedTime = Date.now() - startTime;

    logger.info('Idempotency cleanup completed', {
      keyPrefix,
      deletedCount: result.deletedCount,
      errorCount: result.errorCount,
      totalScanned: result.totalScanned,
      elapsedTime,
      dryRun: opts.dryRun,
    });

    return {
      ...result,
      elapsedTimeMs: elapsedTime,
    };
  }

  /**
   * Generic SCAN and clean operation with progress tracking
   */
  async scanAndClean(
    scanOptions: ScanOptions,
    processor: (keyInfo: KeyInfo) => Promise<boolean>,
    options: CleanupOptions
  ): Promise<CleanupResult> {
    const opts = { ...this.defaultOptions, ...options };
    const startTime = Date.now();

    let cursor = '0';
    let totalScanned = 0;
    let totalProcessed = 0;
    let totalDeleted = 0;
    let totalErrors = 0;
    let batchNumber = 0;
    const errors: Array<{ key: string; error: string }> = [];

    // Get raw connection for SCAN command
    const rawConnection = await this.getRawConnection();

    do {
      // Check for abort signal
      if (opts.signal.aborted) {
        logger.info('Cleanup operation aborted');
        break;
      }

      // Check for timeout
      if (Date.now() - startTime > opts.timeoutMs) {
        logger.warn('Cleanup operation timed out');
        break;
      }

      batchNumber++;

      try {
        // Perform non-blocking SCAN
        const scanResult = await rawConnection.scan(
          cursor,
          'MATCH', scanOptions.pattern || '*',
          'COUNT', scanOptions.count || opts.batchSize
        );

        cursor = scanResult[0];
        const keys = scanResult[1];
        totalScanned += keys.length;

        // Filter keys based on match criteria
        const keysToProcess: KeyInfo[] = [];

        for (const key of keys) {
          try {
            if (opts.signal.aborted) break;

            // Get key info (TTL and type)
            const ttl = await rawConnection.ttl(key);
            const type = scanOptions.type || await rawConnection.type(key);

            const keyInfo: KeyInfo = { key, ttl: ttl === -2 ? 0 : ttl, type };

            if (scanOptions.match && !scanOptions.match(key, ttl, type)) {
              continue;
            }

            keysToProcess.push(keyInfo);
          } catch (error) {
            logger.warn('Failed to get key info during scan', {
              error: error instanceof Error ? error : new Error(String(error)),
              key,
            });
          }
        }

        // Process keys in batches with concurrency control
        const batches = this.chunkArray(keysToProcess, opts.maxConcurrency);

        for (const batch of batches) {
          if (opts.signal.aborted) break;

          const batchPromises = batch.map(async (keyInfo) => {
            try {
              const shouldDelete = await processor(keyInfo);
              totalProcessed++;

              if (shouldDelete) {
                totalDeleted++;
              }

              return { success: true, keyInfo };
            } catch (error) {
              totalErrors++;
              const errorMessage = error instanceof Error ? error.message : 'Unknown error';
              errors.push({
                key: keyInfo.key,
                error: errorMessage,
              });

              logger.warn('Failed to process key during cleanup', {
                error: error instanceof Error ? error : new Error(String(error)),
                key: keyInfo.key,
              });

              return { success: false, keyInfo, error: errorMessage };
            }
          });

          await Promise.allSettled(batchPromises);
        }

        // Report progress
        const progress: CleanupProgress = {
          totalScanned,
          totalProcessed,
          totalDeleted,
          totalErrors,
          currentBatch: batchNumber,
          totalBatches: cursor === '0' ? batchNumber : -1, // Unknown total
          cursor,
          isComplete: cursor === '0',
          elapsedTimeMs: Date.now() - startTime,
          estimatedTimeRemainingMs: this.calculateEstimatedTimeRemaining(
            totalScanned,
            batchNumber,
            cursor === '0',
            Date.now() - startTime
          ),
        };

        opts.progressCallback(progress);

        // Log progress periodically
        if (batchNumber % 10 === 0 || cursor === '0') {
          logger.debug('Cleanup progress', {
            ...progress,
            keysInCurrentBatch: keys.length,
          });
        }

      } catch (error) {
        totalErrors++;
        logger.error('SCAN operation failed', error instanceof Error ? error : new Error(String(error)), {
          cursor,
          batchNumber,
        });

        // Continue with next cursor if possible
        break;
      }

    } while (cursor !== '0');

    const elapsedTime = Date.now() - startTime;

    return {
      deletedCount: totalDeleted,
      errorCount: totalErrors,
      totalScanned,
      totalProcessed,
      elapsedTimeMs: elapsedTime,
      errors,
    };
  }

  /**
   * Cleans up expired keys across all key patterns
   */
  async cleanupExpiredKeys(
    patterns: string[],
    options: CleanupOptions = {}
  ): Promise<CleanupResult> {
    const opts = { ...this.defaultOptions, ...options };
    const startTime = Date.now();

    logger.info('Starting expired keys cleanup', {
      patterns,
      batchSize: opts.batchSize,
      dryRun: opts.dryRun,
    });

    let totalDeleted = 0;
    let totalErrors = 0;
    let totalScanned = 0;
    let totalProcessed = 0;
    const allErrors: Array<{ key: string; error: string }> = [];

    for (const pattern of patterns) {
      if (opts.signal.aborted) break;

      try {
        const result = await this.scanAndClean(
          {
            pattern,
            count: opts.batchSize,
            match: (key: string, ttl?: number) => {
              // Only process keys that are expired
              return ttl !== undefined && ttl <= 0;
            },
          },
          async (keyInfo: KeyInfo) => {
            if (opts.dryRun) {
              logger.debug('Dry run: would delete expired key', { key: keyInfo.key });
              return true;
            }

            await this.redis.del(keyInfo.key);
            logger.debug('Deleted expired key', { key: keyInfo.key });
            return true;
          },
          opts
        );

        totalDeleted += result.deletedCount;
        totalErrors += result.errorCount;
        totalScanned += result.totalScanned;
        totalProcessed += result.totalProcessed;
        allErrors.push(...result.errors);

      } catch (error) {
        totalErrors++;
        logger.error('Failed to cleanup pattern', error instanceof Error ? error : new Error(String(error)), {
          pattern,
        });
      }
    }

    const elapsedTime = Date.now() - startTime;

    logger.info('Expired keys cleanup completed', {
      patterns,
      deletedCount: totalDeleted,
      errorCount: totalErrors,
      totalScanned,
      elapsedTime,
      dryRun: opts.dryRun,
    });

    return {
      deletedCount: totalDeleted,
      errorCount: totalErrors,
      totalScanned,
      totalProcessed,
      elapsedTimeMs: elapsedTime,
      errors: allErrors,
    };
  }

  /**
   * Gets Redis memory usage statistics without blocking operations
   */
  async getMemoryUsage(patterns: string[] = ['*']): Promise<{
    totalKeys: number;
    totalMemory: number;
    memoryByType: Record<string, number>;
    largestKeys: Array<{ key: string; memory: number; type: string }>;
  }> {
    const rawConnection = await this.getRawConnection();

    // Get memory info
    const memoryInfo = await rawConnection.info('memory');
    const memoryLines = memoryInfo.split('\r\n');

    let totalMemory = 0;
    const memoryByType: Record<string, number> = {};

    for (const line of memoryLines) {
      if (line.includes('used_memory_human:')) {
        const memoryStr = line.split(':')[1] || '';
        totalMemory = this.parseMemoryString(memoryStr);
      }
    }

    // Sample keys for size analysis (limited to avoid blocking)
    const sampledKeys: Array<{ key: string; memory: number; type: string }> = [];
    let totalKeys = 0;

    for (const pattern of patterns) {
      let cursor = '0';
      const sampleSize = 100; // Sample only first 100 keys per pattern

      do {
        const scanResult = await rawConnection.scan(cursor, 'MATCH', pattern, 'COUNT', Math.min(50, sampleSize));
        cursor = scanResult[0];
        const keys = scanResult[1];
        totalKeys += keys.length;

        for (const key of keys.slice(0, sampleSize - sampledKeys.length)) {
          if (sampledKeys.length >= sampleSize) break;

          try {
            const type = await rawConnection.type(key);
            const memory = await this.estimateKeyMemory(rawConnection, key, type);

            sampledKeys.push({ key, memory, type });
            memoryByType[type] = (memoryByType[type] || 0) + memory;
          } catch (error) {
            // Skip keys that can't be analyzed
          }
        }

        if (sampledKeys.length >= sampleSize) break;
      } while (cursor !== '0' && sampledKeys.length < sampleSize);
    }

    // Sort by memory usage
    sampledKeys.sort((a, b) => b.memory - a.memory);

    return {
      totalKeys,
      totalMemory,
      memoryByType,
      largestKeys: sampledKeys.slice(0, 20),
    };
  }

  // =============================================================================
  // Private Helper Methods
  // =============================================================================

  private async getRawConnection(): Promise<Redis> {
    if ('getRawConnection' in this.redis) {
      return await (this.redis as PooledRedisClient).getRawConnection();
    }
    return this.redis as Redis;
  }

  private chunkArray<T>(array: T[], chunkSize: number): T[][] {
    const chunks: T[][] = [];
    for (let i = 0; i < array.length; i += chunkSize) {
      chunks.push(array.slice(i, i + chunkSize));
    }
    return chunks;
  }

  private calculateEstimatedTimeRemaining(
    totalScanned: number,
    batchNumber: number,
    isComplete: boolean,
    elapsedTime: number
  ): number {
    if (isComplete || totalScanned === 0) {
      return 0;
    }

    const avgTimePerBatch = elapsedTime / batchNumber;
    // Estimate total batches based on current progress
    const estimatedTotalBatches = batchNumber * 2; // Rough estimate
    const remainingBatches = estimatedTotalBatches - batchNumber;

    return remainingBatches * avgTimePerBatch;
  }

  private parseMemoryString(memoryStr: string): number {
    const units: Record<string, number> = {
      'b': 1,
      'k': 1024,
      'kb': 1024,
      'm': 1024 * 1024,
      'mb': 1024 * 1024,
      'g': 1024 * 1024 * 1024,
      'gb': 1024 * 1024 * 1024,
    };

    const match = memoryStr.toLowerCase().match(/^([\d.]+)([a-z]*)$/);
    if (!match) return 0;

    const [, valueStr, unit] = match;
    const value = parseFloat(valueStr);
    const multiplier = units[unit] || 1;

    return Math.round(value * multiplier);
  }

  private async estimateKeyMemory(connection: Redis, key: string, type: string): Promise<number> {
    try {
      switch (type) {
        case 'string':
          const value = await connection.get(key);
          return value ? Buffer.byteLength(value, 'utf8') : 0;

        case 'hash':
          const hash = await connection.hgetall(key);
          return Object.entries(hash).reduce((size, [field, value]) =>
            size + Buffer.byteLength(field, 'utf8') + Buffer.byteLength(value, 'utf8'), 0);

        case 'list':
          const list = await connection.lrange(key, 0, -1);
          return list.reduce((size, item) => size + Buffer.byteLength(item, 'utf8'), 0);

        case 'set':
          const set = await connection.smembers(key);
          return set.reduce((size, item) => size + Buffer.byteLength(item, 'utf8'), 0);

        case 'zset':
          const zset = await connection.zrange(key, 0, -1, 'WITHSCORES');
          return zset.reduce((size, item) =>
            size + Buffer.byteLength(typeof item === 'string' ? item : String(item), 'utf8'), 0);

        default:
          return 0;
      }
    } catch (error) {
      return 0;
    }
  }
}

// =============================================================================
// Factory Functions and Utilities
// =============================================================================

/**
 * Creates a Redis cleanup manager
 */
export function createRedisCleanupManager(
  redis: Redis | PooledRedisClient,
  options?: CleanupOptions
): RedisCleanupManager {
  return new RedisCleanupManager(redis, options);
}

/**
 * Utility function for quick cleanup with sensible defaults
 */
export async function quickCleanup(
  redis: Redis | PooledRedisClient,
  keyPrefix: string,
  ttlSeconds: number,
  options: Partial<CleanupOptions> = {}
): Promise<CleanupResult> {
  const manager = new RedisCleanupManager(redis, options);
  return manager.cleanupIdempotencyRecords(keyPrefix, ttlSeconds, options);
}

/**
 * Progress reporting utility
 */
export class CleanupProgressReporter {
  private lastReport = 0;
  private reportIntervalMs: number;

  constructor(reportIntervalMs: number = 5000) {
    this.reportIntervalMs = reportIntervalMs;
  }

  createCallback(operation: string): (progress: CleanupProgress) => void {
    return (progress: CleanupProgress) => {
      const now = Date.now();
      if (now - this.lastReport >= this.reportIntervalMs || progress.isComplete) {
        this.lastReport = now;

        const percentage = progress.totalScanned > 0
          ? Math.round((progress.totalProcessed / progress.totalScanned) * 100)
          : 0;

        const rate = progress.elapsedTimeMs > 0
          ? Math.round(progress.totalProcessed / (progress.elapsedTimeMs / 1000))
          : 0;

        logger.info(`${operation} progress`, {
          percentage: `${percentage}%`,
          processed: progress.totalProcessed,
          deleted: progress.totalDeleted,
          errors: progress.totalErrors,
          rate: `${rate} keys/sec`,
          eta: progress.estimatedTimeRemainingMs > 0
            ? `${Math.round(progress.estimatedTimeRemainingMs / 1000)}s`
            : 'unknown',
        });
      }
    };
  }
}

// =============================================================================
// Custom Error Class
// =============================================================================

export class RedisCleanupError extends IngestionError {
  constructor(message: string, code: string, details?: any) {
    super(message, code, details);
    this.name = 'RedisCleanupError';
  }
}

// =============================================================================
// Export
// =============================================================================

export default {
  RedisCleanupManager,
  createRedisCleanupManager,
  quickCleanup,
  CleanupProgressReporter,
  RedisCleanupError,
};
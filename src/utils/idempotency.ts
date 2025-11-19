/**
 * Redis-based idempotency helper for deduplication
 * Prevents duplicate processing of operations, ensuring exactly-once semantics
 */

import Redis from 'ioredis';
import { logger } from './logger';
import { redisUtils, PooledRedisClient, redisManager } from '../config/redis';
import { IngestionError } from '../types';
import { RedisCleanupManager } from './redis-cleanup';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface IdempotencyOptions {
  ttlSeconds?: number;
  keyPrefix?: string;
  valueSerializer?: (data: any) => string;
  valueDeserializer?: (data: string) => any;
  lockTtlSeconds?: number;
  maxLockRetries?: number;
  lockRetryDelayMs?: number;
}

export interface IdempotencyRecord {
  status: 'pending' | 'completed' | 'failed';
  result?: any;
  error?: string;
  createdAt: number;
  updatedAt: number;
  attempts?: number;
  metadata?: Record<string, any>;
}

export interface IdempotencyResult<T = any> {
  isDuplicate: boolean;
  record?: IdempotencyRecord;
  result?: T;
  error?: string;
}

export interface ProcessWithIdempotencyOptions<T> extends IdempotencyOptions {
  operation: () => Promise<T>;
  key: string;
  metadata?: Record<string, any>;
  onDuplicate?: (record: IdempotencyRecord) => T | Promise<T>;
  onFailure?: (error: Error, attempts: number) => void | Promise<void>;
}

export type IdempotencyStatus = 'pending' | 'completed' | 'failed' | 'not_found';

// =============================================================================
// Idempotency Manager Class
// =============================================================================

export class IdempotencyManager {
  private redis: Redis | PooledRedisClient;
  private options: Required<IdempotencyOptions>;
  private cleanupManager: RedisCleanupManager;

  constructor(redis: Redis | PooledRedisClient, options: IdempotencyOptions = {}) {
    this.redis = redis;
    this.options = {
      ttlSeconds: options.ttlSeconds || 3600, // 1 hour default
      keyPrefix: options.keyPrefix || 'idempotency:',
      valueSerializer: options.valueSerializer || JSON.stringify,
      valueDeserializer: options.valueDeserializer || JSON.parse,
      lockTtlSeconds: options.lockTtlSeconds || 30, // 30 seconds default
      maxLockRetries: options.maxLockRetries || 10,
      lockRetryDelayMs: options.lockRetryDelayMs || 100,
    };

    this.cleanupManager = new RedisCleanupManager(redis, {
      batchSize: 100,
      maxConcurrency: 5,
      timeoutMs: 60000, // 1 minute timeout for cleanup operations
    });

    logger.debug('Idempotency manager initialized', {
      keyPrefix: this.options.keyPrefix,
      ttlSeconds: this.options.ttlSeconds,
      lockTtlSeconds: this.options.lockTtlSeconds,
    });
  }

  /**
   * Gets an idempotency record
   */
  async getRecord(key: string): Promise<IdempotencyRecord | null> {
    try {
      const fullKey = this.buildKey(key);
      const value = await this.redis.get(fullKey);

      if (!value) {
        return null;
      }

      const record = this.options.valueDeserializer(value) as IdempotencyRecord;
      return record;
    } catch (error) {
      logger.error('Failed to get idempotency record', error instanceof Error ? error : new Error(String(error)), {
        key,
      });
      throw new IdempotencyError(`Failed to get record for key: ${key}`, 'GET_RECORD_FAILED', { key });
    }
  }

  /**
   * Creates a new idempotency record with pending status
   */
  async createRecord(
    key: string,
    metadata?: Record<string, any>
  ): Promise<IdempotencyRecord> {
    const now = Date.now();
    const record: IdempotencyRecord = {
      status: 'pending',
      createdAt: now,
      updatedAt: now,
      attempts: 1,
      metadata,
    };

    try {
      const fullKey = this.buildKey(key);
      const serializedRecord = this.options.valueSerializer(record);

      // Use SET with NX to ensure atomic creation
      const result = await this.redis.set(
        fullKey,
        serializedRecord,
        'EX',
        this.options.ttlSeconds,
        'NX'
      );

      if (result !== 'OK') {
        throw new IdempotencyError(`Record already exists for key: ${key}`, 'RECORD_EXISTS', { key });
      }

      logger.debug('Created idempotency record', {
        key,
        status: record.status,
        ttlSeconds: this.options.ttlSeconds,
      });

      return record;
    } catch (error) {
      if (error instanceof IdempotencyError) {
        throw error;
      }

      logger.error('Failed to create idempotency record', error instanceof Error ? error : new Error(String(error)), {
        key,
      });
      throw new IdempotencyError(`Failed to create record for key: ${key}`, 'CREATE_RECORD_FAILED', { key });
    }
  }

  /**
   * Updates an existing idempotency record
   */
  async updateRecord(
    key: string,
    updates: Partial<Pick<IdempotencyRecord, 'status' | 'result' | 'error' | 'metadata' | 'attempts'>>
  ): Promise<IdempotencyRecord> {
    try {
      const fullKey = this.buildKey(key);

      // Get existing record first
      const existingRecord = await this.getRecord(key);
      if (!existingRecord) {
        throw new IdempotencyError(`Record not found for key: ${key}`, 'RECORD_NOT_FOUND', { key });
      }

      // Update record with new values
      const updatedRecord: IdempotencyRecord = {
        ...existingRecord,
        ...updates,
        updatedAt: Date.now(),
        attempts: updates.attempts ? updates.attempts : (existingRecord.attempts || 1) + 1,
      };

      const serializedRecord = this.options.valueSerializer(updatedRecord);

      // Update with new TTL
      await this.redis.setex(fullKey, this.options.ttlSeconds, serializedRecord);

      logger.debug('Updated idempotency record', {
        key,
        status: updatedRecord.status,
        updates: Object.keys(updates),
      });

      return updatedRecord;
    } catch (error) {
      if (error instanceof IdempotencyError) {
        throw error;
      }

      logger.error('Failed to update idempotency record', error instanceof Error ? error : new Error(String(error)), {
        key,
      });
      throw new IdempotencyError(`Failed to update record for key: ${key}`, 'UPDATE_RECORD_FAILED', { key });
    }
  }

  /**
   * Marks a record as completed with the result
   */
  async completeRecord<T>(key: string, result: T): Promise<IdempotencyRecord> {
    return this.updateRecord(key, {
      status: 'completed',
      result,
    });
  }

  /**
   * Marks a record as failed with an error message
   */
  async failRecord(key: string, error: string): Promise<IdempotencyRecord> {
    return this.updateRecord(key, {
      status: 'failed',
      error,
    });
  }

  /**
   * Deletes an idempotency record
   */
  async deleteRecord(key: string): Promise<boolean> {
    try {
      const fullKey = this.buildKey(key);
      const result = await this.redis.del(fullKey);

      logger.debug('Deleted idempotency record', {
        key,
        deleted: result > 0,
      });

      return result > 0;
    } catch (error) {
      logger.error('Failed to delete idempotency record', error instanceof Error ? error : new Error(String(error)), {
        key,
      });
      throw new IdempotencyError(`Failed to delete record for key: ${key}`, 'DELETE_RECORD_FAILED', { key });
    }
  }

  /**
   * Checks if a key has been processed before
   */
  async checkDuplicate(key: string): Promise<IdempotencyResult> {
    try {
      const record = await this.getRecord(key);

      if (!record) {
        return { isDuplicate: false };
      }

      const result: IdempotencyResult = {
        isDuplicate: true,
        record,
      };

      if (record.status === 'completed') {
        result.result = record.result;
      } else if (record.status === 'failed') {
        result.error = record.error;
      }

      return result;
    } catch (error) {
      logger.error('Failed to check idempotency duplicate', error instanceof Error ? error : new Error(String(error)), {
        key,
      });
      throw new IdempotencyError(`Failed to check duplicate for key: ${key}`, 'CHECK_DUPLICATE_FAILED', { key });
    }
  }

  /**
   * Acquires a distributed lock for a key
   */
  async acquireLock(key: string): Promise<string | null> {
    const lockKey = `${this.options.keyPrefix}lock:${key}`;
    const lockValue = `${Date.now()}-${Math.random()}`;

    try {
      for (let attempt = 0; attempt < this.options.maxLockRetries; attempt++) {
        const result = await this.redis.set(
          lockKey,
          lockValue,
          'PX',
          this.options.lockTtlSeconds * 1000,
          'NX'
        );

        if (result === 'OK') {
          logger.debug('Acquired idempotency lock', {
            key,
            lockValue,
            attempt: attempt + 1,
          });
          return lockValue;
        }

        if (attempt < this.options.maxLockRetries - 1) {
          await new Promise(resolve => setTimeout(resolve, this.options.lockRetryDelayMs));
        }
      }

      logger.warn('Failed to acquire idempotency lock', {
        key,
        maxRetries: this.options.maxLockRetries,
      });

      return null;
    } catch (error) {
      logger.error('Error acquiring idempotency lock', error instanceof Error ? error : new Error(String(error)), {
        key,
      });
      throw new IdempotencyError(`Failed to acquire lock for key: ${key}`, 'LOCK_ACQUIRE_FAILED', { key });
    }
  }

  /**
   * Releases a distributed lock
   */
  async releaseLock(key: string, lockValue: string): Promise<boolean> {
    const lockKey = `${this.options.keyPrefix}lock:${key}`;

    try {
      const script = `
        if redis.call("GET", KEYS[1]) == ARGV[1] then
          return redis.call("DEL", KEYS[1])
        else
          return 0
        end
      `;

      const result = await this.redis.eval(script, 1, lockKey, lockValue) as number;

      const released = result === 1;
      logger.debug('Released idempotency lock', {
        key,
        lockValue,
        released,
      });

      return released;
    } catch (error) {
      logger.error('Error releasing idempotency lock', error instanceof Error ? error : new Error(String(error)), {
        key,
        lockValue,
      });
      throw new IdempotencyError(`Failed to release lock for key: ${key}`, 'LOCK_RELEASE_FAILED', { key });
    }
  }

  /**
   * Processes an operation with idempotency guarantees
   */
  async processWithIdempotency<T>(
    key: string,
    operation: () => Promise<T>,
    options: {
      metadata?: Record<string, any>;
      onDuplicate?: (record: IdempotencyRecord) => T | Promise<T>;
      onFailure?: (error: Error, attempts: number) => void | Promise<void>;
    } = {}
  ): Promise<T> {
    const { metadata, onDuplicate, onFailure } = options;

    logger.debug('Starting idempotent operation', {
      key,
      hasMetadata: !!metadata,
    });

    try {
      // Check for existing record
      const duplicateCheck = await this.checkDuplicate(key);

      if (duplicateCheck.isDuplicate && duplicateCheck.record) {
        logger.info('Found existing idempotency record', {
          key,
          status: duplicateCheck.record.status,
          createdAt: duplicateCheck.record.createdAt,
          attempts: duplicateCheck.record.attempts,
        });

        if (duplicateCheck.record.status === 'completed') {
          if (onDuplicate) {
            const result = await onDuplicate(duplicateCheck.record);
            return result;
          }
          return duplicateCheck.result;
        }

        if (duplicateCheck.record.status === 'failed') {
          throw new IdempotencyError(
            `Operation previously failed: ${duplicateCheck.error}`,
            'PREVIOUSLY_FAILED',
            { key, error: duplicateCheck.error }
          );
        }

        if (duplicateCheck.record.status === 'pending') {
          throw new IdempotencyError(
            'Operation is currently in progress',
            'OPERATION_PENDING',
            { key }
          );
        }
      }

      // Acquire lock for this operation
      const lockValue = await this.acquireLock(key);
      if (!lockValue) {
        throw new IdempotencyError('Failed to acquire lock for operation', 'LOCK_FAILED', { key });
      }

      try {
        // Create new record (this will fail if another process created it first)
        const record = await this.createRecord(key, metadata);

        logger.info('Executing idempotent operation', {
          key,
          recordId: `${record.createdAt}-${record.attempts}`,
        });

        // Execute the operation
        const result = await operation();

        // Mark as completed
        await this.completeRecord(key, result);

        logger.info('Idempotent operation completed successfully', {
          key,
          recordId: `${record.createdAt}-${record.attempts}`,
        });

        return result;

      } finally {
        // Always release the lock
        await this.releaseLock(key, lockValue);
      }

    } catch (error) {
      if (error instanceof IdempotencyError) {
        // Handle our custom errors
        const record = await this.getRecord(key).catch(() => null);
        if (record && onFailure) {
          await onFailure(error, record.attempts || 1);
        }
        throw error;
      }

      // Handle unexpected errors
      const errorObj = error instanceof Error ? error : new Error(String(error));
      logger.error('Idempotent operation failed', errorObj, {
        key,
      });

      try {
        await this.failRecord(key, errorObj.message);
      } catch (failError) {
        logger.error('Failed to mark operation as failed', failError instanceof Error ? failError : new Error(String(failError)), {
          key,
        });
      }

      if (onFailure) {
        const record = await this.getRecord(key).catch(() => null);
        await onFailure(errorObj, record?.attempts || 1);
      }

      throw error;
    }
  }

  /**
   * Cleans up expired records using non-blocking SCAN operations
   */
  async cleanup(): Promise<number> {
    try {
      logger.debug('Starting idempotency cleanup with SCAN operations', {
        keyPrefix: this.options.keyPrefix,
        ttlSeconds: this.options.ttlSeconds,
      });

      const result = await this.cleanupManager.cleanupIdempotencyRecords(
        this.options.keyPrefix,
        this.options.ttlSeconds,
        {
          batchSize: 100,
          maxConcurrency: 5,
          timeoutMs: 60000,
        }
      );

      logger.info('Idempotency cleanup completed', {
        deletedCount: result.deletedCount,
        totalScanned: result.totalScanned,
        totalProcessed: result.totalProcessed,
        errorCount: result.errorCount,
        elapsedTime: Math.round(result.elapsedTimeMs / 1000),
      });

      return result.deletedCount;
    } catch (error) {
      logger.error('Idempotency cleanup failed', error instanceof Error ? error : new Error(String(error)));
      throw new IdempotencyError('Cleanup operation failed', 'CLEANUP_FAILED');
    }
  }

  /**
   * Gets statistics about idempotency records using non-blocking SCAN operations
   */
  async getStats(): Promise<{
    total: number;
    pending: number;
    completed: number;
    failed: number;
  }> {
    try {
      logger.debug('Getting idempotency stats with SCAN operations', {
        keyPrefix: this.options.keyPrefix,
      });

      const stats = {
        total: 0,
        pending: 0,
        completed: 0,
        failed: 0,
      };

      // Get raw connection for SCAN operations
      const rawConnection = await this.getRawConnection();
      const pattern = `${this.options.keyPrefix}*`;
      let cursor = '0';
      let totalScanned = 0;

      do {
        // Use SCAN instead of KEYS to avoid blocking
        const scanResult = await rawConnection.scan(cursor, 'MATCH', pattern, 'COUNT', 100);
        cursor = scanResult[0];
        const keys = scanResult[1];
        totalScanned += keys.length;

        // Process keys in batches to avoid pipeline blocking
        const batches = this.chunkArray(keys, 10);

        for (const batch of batches) {
          const pipeline = rawConnection.pipeline();

          // Add MGET operations to pipeline
          for (const key of batch) {
            if (key.includes(':lock:')) {
              continue; // Skip lock keys
            }
            pipeline.get(key);
          }

          const results = await pipeline.exec();

          if (results) {
            for (const [err, value] of results) {
              if (err) {
                logger.warn('Failed to get key during stats collection', err);
                continue;
              }

              if (!value) {
                continue;
              }

              try {
                const record = this.options.valueDeserializer(value as string) as IdempotencyRecord;
                stats.total++;

                switch (record.status) {
                  case 'pending':
                    stats.pending++;
                    break;
                  case 'completed':
                    stats.completed++;
                    break;
                  case 'failed':
                    stats.failed++;
                    break;
                }
              } catch (parseError) {
                // Skip invalid records silently
                logger.debug('Failed to parse record during stats', {
                  error: parseError instanceof Error ? parseError : new Error(String(parseError))
                });
              }
            }
          }
        }

        // Add small delay between SCAN iterations to be gentle on Redis
        if (cursor !== '0') {
          await new Promise(resolve => setTimeout(resolve, 1));
        }

      } while (cursor !== '0');

      logger.debug('Idempotency stats collection completed', {
        total: stats.total,
        pending: stats.pending,
        completed: stats.completed,
        failed: stats.failed,
        totalScanned,
      });

      return stats;
    } catch (error) {
      logger.error('Failed to get idempotency stats', error instanceof Error ? error : new Error(String(error)));
      throw new IdempotencyError('Failed to get statistics', 'GET_STATS_FAILED');
    }
  }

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

  private buildKey(key: string): string {
    return `${this.options.keyPrefix}${key}`;
  }
}

// =============================================================================
// Custom Error Class
// =============================================================================

export class IdempotencyError extends IngestionError {
  constructor(message: string, code: string, details?: any) {
    super(message, code, details);
    this.name = 'IdempotencyError';
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Creates an idempotency manager with the given Redis client
 */
export function createIdempotencyManager(redis: Redis | PooledRedisClient, options?: IdempotencyOptions): IdempotencyManager {
  return new IdempotencyManager(redis, options);
}

/**
 * Creates a default idempotency manager using the shared Redis connection pool
 */
export function createDefaultIdempotencyManager(options?: IdempotencyOptions): IdempotencyManager {
  const pooledRedis = redisManager.getCacheConnection();
  return new IdempotencyManager(pooledRedis as any, options);
}

// =============================================================================
// Decorator for Automatic Idempotency
// =============================================================================

/**
 * Decorator that makes a method idempotent
 */
export function idempotent(options: {
  keyGenerator?: (...args: any[]) => string;
  ttlSeconds?: number;
  onDuplicate?: (record: IdempotencyRecord) => any;
} = {}) {
  return function (target: any, propertyName: string, descriptor: PropertyDescriptor) {
    const method = descriptor.value;
    const idempotencyManager = createDefaultIdempotencyManager({
      ttlSeconds: options.ttlSeconds,
    });

    descriptor.value = async function (...args: any[]) {
      const key = options.keyGenerator
        ? options.keyGenerator(...args)
        : `${target.constructor.name}.${propertyName}-${JSON.stringify(args)}`;

      return idempotencyManager.processWithIdempotency(
        key,
        () => method.apply(this, args),
        {
          metadata: { className: target.constructor.name, methodName: propertyName },
          onDuplicate: options.onDuplicate,
        }
      );
    };

    return descriptor;
  };
}

// =============================================================================
// Export
// =============================================================================

export default {
  IdempotencyManager,
  createIdempotencyManager,
  createDefaultIdempotencyManager,
  idempotent,
  IdempotencyError,
};
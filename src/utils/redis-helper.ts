/**
 * Redis V5 API Compatibility Helper
 * Ensures all Redis operations use correct ioredis v5 syntax and methods
 * Provides type-safe Redis operations with proper error handling
 */

import { Redis } from 'ioredis';
import { logger, createComponentLogger } from './logger';

// Type for the Redis connection (could be Redis instance or pooled client)
type RedisConnection = Redis | any;

const redisLogger = createComponentLogger('redis-helper');

export class RedisHelper {
  constructor(private redis: RedisConnection) {}

  /**
   * Gets the actual Redis connection from either direct Redis or pooled client
   */
  private async getConnection(): Promise<any> {
    // Check if it's a pooled client with getConnection method
    if (this.redis && typeof this.redis.getConnection === 'function') {
      return await this.redis.getConnection();
    }
    // Otherwise, assume it's a direct Redis connection
    return this.redis;
  }

  // String operations
  async get(key: string): Promise<string | null> {
    try {
      const connection = await this.getConnection();
      return await connection.get(key);
    } catch (error) {
      redisLogger.error('Redis GET failed', error as Error, { key });
      return null;
    }
  }

  async set(key: string, value: string): Promise<'OK'> {
    try {
      const connection = await this.getConnection();
      return await connection.set(key, value);
    } catch (error) {
      redisLogger.error('Redis SET failed', error as Error, { key, value });
      throw error;
    }
  }

  async setex(key: string, seconds: number, value: string): Promise<'OK'> {
    try {
      const connection = await this.getConnection();
      return await connection.setex(key, seconds, value);
    } catch (error) {
      redisLogger.error('Redis SETEX failed', error as Error, { key, seconds });
      throw error;
    }
  }

  async del(key: string | string[]): Promise<number> {
    try {
      const connection = await this.getConnection();
      // Handle both string and string array correctly for ioredis v5
      if (Array.isArray(key)) {
        return await connection.del(...key);
      } else {
        return await connection.del(key);
      }
    } catch (error) {
      redisLogger.error('Redis DEL failed', error as Error, { key });
      throw error;
    }
  }

  async exists(key: string): Promise<number> {
    try {
      return await this.redis.exists(key);
    } catch (error) {
      redisLogger.error('Redis EXISTS failed', error as Error, { key });
      return 0;
    }
  }

  // Hash operations - ioredis v5 compatible
  async hget(key: string, field: string): Promise<string | null> {
    try {
      return await this.redis.hget(key, field);
    } catch (error) {
      redisLogger.error('Redis HGET failed', error as Error, { key, field });
      return null;
    }
  }

  async hset(key: string, field: string, value: string): Promise<number> {
    try {
      const connection = await this.getConnection();
      return await connection.hset(key, field, value);
    } catch (error) {
      redisLogger.error('Redis HSET failed', error as Error, { key, field, value });
      throw error;
    }
  }

  async hsetnx(key: string, field: string, value: string): Promise<number> {
    try {
      return await this.redis.hsetnx(key, field, value);
    } catch (error) {
      redisLogger.error('Redis HSETNX failed', error as Error, { key, field, value });
      return 0;
    }
  }

  async hexists(key: string, field: string): Promise<number> {
    try {
      const connection = await this.getConnection();
      return await connection.hexists(key, field);
    } catch (error) {
      redisLogger.error('Redis HEXISTS failed', error as Error, { key, field });
      return 0;
    }
  }

  async hgetall(key: string): Promise<Record<string, string>> {
    try {
      const connection = await this.getConnection();
      return await connection.hgetall(key);
    } catch (error) {
      redisLogger.error('Redis HGETALL failed', error as Error, { key });
      return {};
    }
  }

  async hincrby(key: string, field: string, increment: number): Promise<number> {
    try {
      return await this.redis.hincrby(key, field, increment);
    } catch (error) {
      redisLogger.error('Redis HINCRBY failed', error as Error, { key, field, increment });
      return 0;
    }
  }

  async hdel(key: string, field: string | string[]): Promise<number> {
    try {
      // Handle both string and string array correctly for ioredis v5
      if (Array.isArray(field)) {
        return await this.redis.hdel(key, ...field);
      } else {
        return await this.redis.hdel(key, field);
      }
    } catch (error) {
      redisLogger.error('Redis HDEL failed', error as Error, { key, field });
      return 0;
    }
  }

  async hmget(key: string, fields: string[]): Promise<Array<string | null>> {
    try {
      return await this.redis.hmget(key, ...fields);
    } catch (error) {
      redisLogger.error('Redis HMGET failed', error as Error, { key, fields });
      return fields.map(() => null);
    }
  }

  // Multiple field operations
  async hmset(key: string, data: Record<string, string>): Promise<'OK'> {
    try {
      return await this.redis.hmset(key, data);
    } catch (error) {
      redisLogger.error('Redis HMSET failed', error as Error, { key, data });
      throw error;
    }
  }

  // Eval operations - ioredis v5 compatible
  async eval(script: string, numKeys: number, ...args: any[]): Promise<any> {
    try {
      return await this.redis.eval(script, numKeys, ...args);
    } catch (error) {
      redisLogger.error('Redis EVAL failed', error as Error, { script, numKeys, args });
      throw error;
    }
  }

  // Connection and utility methods
  async ping(): Promise<string> {
    try {
      const connection = await this.getConnection();
      return await connection.ping();
    } catch (error) {
      redisLogger.error('Redis PING failed', error as Error);
      throw error;
    }
  }

  async info(...sections: string[]): Promise<string> {
    try {
      return await this.redis.info(...sections);
    } catch (error) {
      redisLogger.error('Redis INFO failed', error as Error, { sections });
      return '';
    }
  }

  // Pipeline support
  pipeline() {
    return this.redis.pipeline();
  }

  // Multi operations
  multi() {
    return this.redis.multi();
  }

  // Raw connection access (for advanced operations)
  getRawConnection() {
    // This returns the underlying Redis connection for advanced operations
    // Use with caution as it bypasses our error handling
    return (this.redis as any).getRawConnection?.();
  }

  // Transaction helpers
  async transaction<T>(operations: () => Promise<T>): Promise<T> {
    const multi = this.redis.multi();
    try {
      const result = await operations();
      await multi.exec();
      return result;
    } catch (error) {
      redisLogger.error('Redis transaction failed', error as Error);
      await multi.discard();
      throw error;
    }
  }

  // Connection monitoring
  async isReady(): Promise<boolean> {
    try {
      await this.redis.ping();
      return true;
    } catch (error) {
      redisLogger.error('Redis is not ready', error as Error);
      return false;
    }
  }

  // Batch operations for better performance
  async mget(keys: string[]): Promise<Array<string | null>> {
    try {
      const pipeline = this.pipeline();
      keys.forEach(key => pipeline.get(key));
      const results = await pipeline.exec();
      return results.map(result => result[1] as string | null);
    } catch (error) {
      redisLogger.error('Redis MGET failed', error as Error, { keys });
      return keys.map(() => null);
    }
  }

  async mset(keyValuePairs: Array<[string, string]>): Promise<'OK'> {
    try {
      // Use Redis mset directly for atomicity
      const args = keyValuePairs.flat();
      return await this.redis.mset(...args);
    } catch (error) {
      redisLogger.error('Redis MSET failed', error as Error, { keyValuePairs });
      throw error;
    }
  }

  // Safety wrapper for all operations
  async safeOperation<T>(operation: string, operationFn: () => Promise<T>): Promise<T | null> {
    try {
      return await operationFn();
    } catch (error) {
      redisLogger.error(`Redis operation failed: ${operation}`, error as Error);
      return null;
    }
  }

  // Stats and monitoring
  async getDebugInfo() {
    try {
      const info = await this.redis.info('server', 'memory', 'clients');
      const ping = await this.redis.ping();
      return {
        status: 'connected',
        ping,
        info,
        connected: true
      };
    } catch (error) {
      return {
        status: 'error',
        error: error instanceof Error ? error.message : 'Unknown error',
        connected: false
      };
    }
  }
}

/**
 * Helper function to create a RedisHelper instance
 */
export function createRedisHelper(redis: RedisConnection): RedisHelper {
  return new RedisHelper(redis);
}

export default RedisHelper;
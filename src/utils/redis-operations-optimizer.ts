/**
 * Redis Operations Optimizer
 * Provides optimized, non-blocking Redis operations with pipelining,
 * batching, and connection pooling for maximum performance
 */

import Redis from 'ioredis';
import { logger } from './logger';
import { PooledRedisClient } from '../config/redis';
import { IngestionError } from '../types';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface BatchOperation<T = any> {
  type: 'get' | 'set' | 'del' | 'exists' | 'expire' | 'incr' | 'hget' | 'hset' | 'hdel' | 'sadd' | 'srem';
  key: string;
  value?: T;
  args?: any[];
  resolve?: (result: any) => void;
  reject?: (error: Error) => void;
}

export interface BatchResult<T = any> {
  success: boolean;
  result?: T;
  error?: string;
  operation: BatchOperation<T>;
}

export interface OptimizerOptions {
  batchSize?: number;
  batchTimeoutMs?: number;
  maxConcurrency?: number;
  enablePipelining?: boolean;
  enableCompression?: boolean;
  retryAttempts?: number;
  retryDelayMs?: number;
  connectionPoolSize?: number;
  enableMetrics?: boolean;
}

export interface OperationMetrics {
  totalBatches: number;
  totalOperations: number;
  successfulOperations: number;
  failedOperations: number;
  averageBatchLatencyMs: number;
  averageOperationLatencyMs: number;
  pipelineEfficiency: number;
  retryCount: number;
  connectionPoolUtilization: number;
}

// =============================================================================
// Redis Operations Optimizer Class
// =============================================================================

export class RedisOperationsOptimizer {
  private redis: Redis | PooledRedisClient;
  private options: Required<OptimizerOptions>;
  private operationQueue: BatchOperation[] = [];
  private batchTimer: NodeJS.Timeout | null = null;
  private metrics: OperationMetrics;
  private isProcessing = false;
  private connectionPool: Redis[] = [];
  private availableConnections: Redis[] = [];

  constructor(redis: Redis | PooledRedisClient, options: OptimizerOptions = {}) {
    this.redis = redis;
    this.options = {
      batchSize: options.batchSize || 100,
      batchTimeoutMs: options.batchTimeoutMs || 10,
      maxConcurrency: options.maxConcurrency || 10,
      enablePipelining: options.enablePipelining ?? true,
      enableCompression: options.enableCompression ?? false,
      retryAttempts: options.retryAttempts || 3,
      retryDelayMs: options.retryDelayMs || 100,
      connectionPoolSize: options.connectionPoolSize || 5,
      enableMetrics: options.enableMetrics ?? process.env.NODE_ENV !== 'test',
    };

    this.metrics = {
      totalBatches: 0,
      totalOperations: 0,
      successfulOperations: 0,
      failedOperations: 0,
      averageBatchLatencyMs: 0,
      averageOperationLatencyMs: 0,
      pipelineEfficiency: 0,
      retryCount: 0,
      connectionPoolUtilization: 0,
    };

    this.initializeConnectionPool().catch(error => {
      logger.error('Failed to initialize connection pool', error instanceof Error ? error : new Error(String(error)));
    });
  }

  /**
   * Optimized GET operation with automatic pipelining
   */
  async get(key: string): Promise<string | null> {
    return this.addToQueue<string>({
      type: 'get',
      key,
    });
  }

  /**
   * Optimized SET operation with automatic pipelining
   */
  async set(key: string, value: string, ...args: any[]): Promise<'OK' | null> {
    return this.addToQueue<'OK' | null>({
      type: 'set',
      key,
      value: value as any,
      args,
    }) as Promise<any>;
  }

  /**
   * Optimized SETEX operation with automatic pipelining
   */
  async setex(key: string, seconds: number, value: string): Promise<'OK' | null> {
    return this.addToQueue<'OK' | null>({
      type: 'set',
      key,
      value: value as any,
      args: ['EX', seconds],
    }) as Promise<any>;
  }

  /**
   * Optimized DEL operation with automatic pipelining
   */
  async del(key: string | string[]): Promise<number> {
    const keys = Array.isArray(key) ? key : [key];
    const promises = keys.map(k =>
      this.addToQueue<number>({
        type: 'del',
        key: k,
      })
    );

    const results = await Promise.all(promises);
    return results.reduce((sum, result) => sum + result, 0);
  }

  /**
   * Optimized MGET operation using pipelining
   */
  async mget(keys: string[]): Promise<(string | null)[]> {
    if (!this.options.enablePipelining || keys.length <= 10) {
      // For small batches, use direct MGET
      const rawConnection = await this.getRawConnection();
      return await rawConnection.mget(keys);
    }

    // For large batches, use pipelined operations
    const batches = this.chunkArray(keys, this.options.batchSize);
    const results: (string | null)[] = [];

    for (const batch of batches) {
      const batchPromises = batch.map(key => this.get(key));
      const batchResults = await Promise.all(batchPromises);
      results.push(...batchResults);
    }

    return results;
  }

  /**
   * Optimized MSET operation using pipelining
   */
  async mset(keyValuePairs: Record<string, string>): Promise<'OK'> {
    if (!this.options.enablePipelining || Object.keys(keyValuePairs).length <= 10) {
      // For small batches, use direct MSET
      const rawConnection = await this.getRawConnection();
      return await rawConnection.mset(keyValuePairs);
    }

    // For large batches, use pipelined operations
    const promises = Object.entries(keyValuePairs).map(([key, value]) =>
      this.set(key, value)
    );

    await Promise.all(promises);
    return 'OK';
  }

  /**
   * Optimized hash operations
   */
  async hget(key: string, field: string): Promise<string | null> {
    return this.addToQueue<string | null>({
      type: 'hget',
      key,
      args: [field],
    });
  }

  async hset(key: string, field: string, value: string): Promise<number> {
    return this.addToQueue<number>({
      type: 'hset',
      key,
      value: value as any,
      args: [field],
    }) as Promise<any>;
  }

  async hgetall(key: string): Promise<Record<string, string>> {
    const rawConnection = await this.getRawConnection();
    return await rawConnection.hgetall(key);
  }

  /**
   * Optimized batch hash operations
   */
  async hmget(key: string, fields: string[]): Promise<(string | null)[]> {
    const rawConnection = await this.getRawConnection();

    if (this.options.enablePipelining && fields.length > 5) {
      const pipeline = rawConnection.pipeline();
      fields.forEach(field => pipeline.hget(key, field));
      const results = await pipeline.exec();
      return results?.map(([_, value]) => value as string | null) || [];
    }

    // For small batches, use direct operations
    const promises = fields.map(field => this.hget(key, field));
    return Promise.all(promises);
  }

  async hmset(key: string, data: Record<string, string>): Promise<'OK' | null> {
    const rawConnection = await this.getRawConnection();

    if (this.options.enablePipelining && Object.keys(data).length > 5) {
      const pipeline = rawConnection.pipeline();
      Object.entries(data).forEach(([field, value]) => pipeline.hset(key, field, value));
      await pipeline.exec();
      return 'OK';
    }

    // For small batches, use direct HMSET
    return await rawConnection.hmset(key, data);
  }

  /**
   * Optimized set operations
   */
  async sadd(key: string, ...members: string[]): Promise<number> {
    return this.addToQueue<number>({
      type: 'sadd',
      key,
      args: members,
    });
  }

  async srem(key: string, ...members: string[]): Promise<number> {
    return this.addToQueue<number>({
      type: 'srem',
      key,
      args: members,
    });
  }

  async smembers(key: string): Promise<string[]> {
    const rawConnection = await this.getRawConnection();
    return await rawConnection.smembers(key);
  }

  /**
   * Optimized increment operations
   */
  async incr(key: string): Promise<number> {
    return this.addToQueue<number>({
      type: 'incr',
      key,
    });
  }

  async incrby(key: string, increment: number): Promise<number> {
    return this.addToQueue<number>({
      type: 'incr',
      key,
      args: [increment],
    });
  }

  /**
   * Batch operations with custom processing
   */
  async batch<T, R>(
    operations: Array<() => Promise<T>>,
    processor?: (results: T[]) => Promise<R>
  ): Promise<R> {
    if (!this.options.enablePipelining || operations.length <= 1) {
      const results = await Promise.all(operations.map(op => op()));
      return processor ? await processor(results) : results as unknown as R;
    }

    const batches = this.chunkArray(operations, this.options.batchSize);
    const allResults: T[] = [];

    for (const batch of batches) {
      const batchResults = await Promise.all(batch.map(op => op()));
      allResults.push(...batchResults);
    }

    return processor ? await processor(allResults) : allResults as unknown as R;
  }

  /**
   * Pipelined transaction
   */
  async transaction<T>(
    operations: Array<(redis: Redis) => Promise<T>>
  ): Promise<T[]> {
    const rawConnection = await this.getRawConnection();
    const pipeline = rawConnection.pipeline();

    // Add operations to pipeline
    for (const operation of operations) {
      operation(pipeline as any);
    }

    const results = await pipeline.exec();
    if (!results) {
      throw new Error('Transaction failed: no results returned');
    }

    return results.map(([err, result]) => {
      if (err) {
        throw new Error(`Transaction operation failed: ${err}`);
      }
      return result as T;
    });
  }

  /**
   * Gets performance metrics
   */
  getMetrics(): OperationMetrics {
    return { ...this.metrics };
  }

  /**
   * Flushes all queued operations immediately
   */
  async flush(): Promise<void> {
    if (this.operationQueue.length > 0) {
      await this.processBatch();
    }
  }

  /**
   * Closes the optimizer and cleans up resources
   */
  async close(): Promise<void> {
    if (this.batchTimer) {
      clearTimeout(this.batchTimer);
      this.batchTimer = null;
    }

    await this.flush();

    // Close connection pool
    for (const connection of this.connectionPool) {
      try {
        await connection.quit();
      } catch (error) {
        logger.warn('Failed to close connection pool connection', error instanceof Error ? error : new Error(String(error)));
      }
    }

    this.connectionPool = [];
    this.availableConnections = [];
  }

  // =============================================================================
  // Private Helper Methods
  // =============================================================================

  private async addToQueue<T>(operation: BatchOperation<T>): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const queuedOperation: BatchOperation<T> = {
        ...operation,
        resolve,
        reject,
      };

      this.operationQueue.push(queuedOperation);

      // Process immediately if batch size reached
      if (this.operationQueue.length >= this.options.batchSize) {
        this.processBatch().catch(error => {
          logger.error('Failed to process batch', error instanceof Error ? error : new Error(String(error)));
        });
      } else if (!this.batchTimer) {
        // Set timer to process batch after timeout
        this.batchTimer = setTimeout(() => {
          this.processBatch().catch(error => {
            logger.error('Failed to process batch on timeout', error instanceof Error ? error : new Error(String(error)));
          });
        }, this.options.batchTimeoutMs);
      }
    });
  }

  private async processBatch(): Promise<void> {
    if (this.isProcessing || this.operationQueue.length === 0) {
      return;
    }

    this.isProcessing = true;

    if (this.batchTimer) {
      clearTimeout(this.batchTimer);
      this.batchTimer = null;
    }

    const batchStartTime = Date.now();
    const batch = this.operationQueue.splice(0, this.options.batchSize);
    this.metrics.totalBatches++;
    this.metrics.totalOperations += batch.length;

    try {
      if (this.options.enablePipelining && batch.length > 1) {
        await this.processBatchWithPipeline(batch);
      } else {
        await this.processBatchSequentially(batch);
      }

      const batchLatency = Date.now() - batchStartTime;
      this.updateMetrics(batchLatency, batch.length);

    } catch (error) {
      logger.error('Batch processing failed', error instanceof Error ? error : new Error(String(error)), {
        batchSize: batch.length,
      });

      // Reject all operations in the batch
      batch.forEach(operation => {
        if (operation.reject) {
          operation.reject(error instanceof Error ? error : new Error(String(error)));
        }
        this.metrics.failedOperations++;
      });
    } finally {
      this.isProcessing = false;

      // Process next batch if there are more operations
      if (this.operationQueue.length > 0) {
        setImmediate(() => {
          this.processBatch().catch(error => {
            logger.error('Failed to process next batch', error instanceof Error ? error : new Error(String(error)));
          });
        });
      }
    }
  }

  private async processBatchWithPipeline(batch: BatchOperation[]): Promise<void> {
    const rawConnection = await this.getRawConnection();
    const pipeline = rawConnection.pipeline();

    // Add operations to pipeline
    batch.forEach(operation => {
      this.addOperationToPipeline(pipeline, operation);
    });

    // Execute pipeline
    const results = await pipeline.exec();

    if (!results) {
      throw new Error('Pipeline execution returned no results');
    }

    // Process results
    results.forEach(([err, result], index) => {
      const operation = batch[index];

      if (err) {
        if (operation.reject) {
          operation.reject(new Error(err.toString()));
        }
        this.metrics.failedOperations++;
      } else {
        if (operation.resolve) {
          operation.resolve(result);
        }
        this.metrics.successfulOperations++;
      }
    });
  }

  private async processBatchSequentially(batch: BatchOperation[]): Promise<void> {
    const rawConnection = await this.getRawConnection();

    for (const operation of batch) {
      try {
        const result = await this.executeOperation(rawConnection, operation);

        if (operation.resolve) {
          operation.resolve(result);
        }
        this.metrics.successfulOperations++;

      } catch (error) {
        if (operation.reject) {
          operation.reject(error instanceof Error ? error : new Error(String(error)));
        }
        this.metrics.failedOperations++;
      }
    }
  }

  private addOperationToPipeline(pipeline: any, operation: BatchOperation): void {
    switch (operation.type) {
      case 'get':
        pipeline.get(operation.key);
        break;
      case 'set':
        if (operation.args) {
          pipeline.set(operation.key, operation.value as any, ...operation.args);
        } else {
          pipeline.set(operation.key, operation.value);
        }
        break;
      case 'del':
        pipeline.del(operation.key);
        break;
      case 'exists':
        pipeline.exists(operation.key);
        break;
      case 'expire':
        pipeline.expire(operation.key, operation.value);
        break;
      case 'incr':
        if (operation.args && operation.args.length > 0) {
          pipeline.incrby(operation.key, operation.args[0]);
        } else {
          pipeline.incr(operation.key);
        }
        break;
      case 'hget':
        pipeline.hget(operation.key, operation.args?.[0]);
        break;
      case 'hset':
        pipeline.hset(operation.key, operation.args?.[0], operation.value);
        break;
      case 'hdel':
        pipeline.hdel(operation.key, ...operation.args);
        break;
      case 'sadd':
        pipeline.sadd(operation.key, ...operation.args);
        break;
      case 'srem':
        pipeline.srem(operation.key, ...operation.args);
        break;
      default:
        throw new Error(`Unsupported operation type: ${operation.type}`);
    }
  }

  private async executeOperation(rawConnection: Redis, operation: BatchOperation): Promise<any> {
    switch (operation.type) {
      case 'get':
        return await rawConnection.get(operation.key);
      case 'set':
        if (operation.args) {
          return await rawConnection.set(operation.key, operation.value as any, ...operation.args);
        } else {
          return await rawConnection.set(operation.key, operation.value);
        }
      case 'del':
        return await rawConnection.del(operation.key);
      case 'exists':
        return await rawConnection.exists(operation.key);
      case 'expire':
        return await rawConnection.expire(operation.key, operation.value);
      case 'incr':
        if (operation.args && operation.args.length > 0) {
          return await rawConnection.incrby(operation.key, operation.args[0]);
        } else {
          return await rawConnection.incr(operation.key);
        }
      case 'hget':
        return await rawConnection.hget(operation.key, operation.args?.[0]);
      case 'hset':
        return await rawConnection.hset(operation.key, operation.args?.[0], operation.value);
      case 'hdel':
        return await rawConnection.hdel(operation.key, ...operation.args);
      case 'sadd':
        return await rawConnection.sadd(operation.key, ...operation.args);
      case 'srem':
        return await rawConnection.srem(operation.key, ...operation.args);
      default:
        throw new Error(`Unsupported operation type: ${operation.type}`);
    }
  }

  private async initializeConnectionPool(): Promise<void> {
    if (!('getRawConnection' in this.redis)) {
      // Direct Redis client, no pooling needed
      return;
    }

    const baseConfig = await this.getBaseConfig();

    for (let i = 0; i < this.options.connectionPoolSize; i++) {
      try {
        const connection = new Redis(baseConfig);
        this.connectionPool.push(connection);
        this.availableConnections.push(connection);
      } catch (error) {
        logger.error('Failed to create connection pool connection', error instanceof Error ? error : new Error(String(error)));
      }
    }
  }

  private async getRawConnection(): Promise<Redis> {
    if ('getRawConnection' in this.redis) {
      // Use connection pool if available
      if (this.availableConnections.length > 0) {
        return this.availableConnections.pop()!;
      }

      // Fallback to main connection
      return await (this.redis as PooledRedisClient).getRawConnection();
    }

    return this.redis as Redis;
  }

  private async getBaseConfig(): Promise<any> {
    // This would need to be implemented based on your Redis configuration
    // For now, return a basic configuration
    return {
      host: process.env.REDIS_HOST || 'localhost',
      port: parseInt(process.env.REDIS_PORT || '6379'),
      password: process.env.REDIS_PASSWORD,
      db: parseInt(process.env.REDIS_DB || '0'),
    };
  }

  private chunkArray<T>(array: T[], chunkSize: number): T[][] {
    const chunks: T[][] = [];
    for (let i = 0; i < array.length; i += chunkSize) {
      chunks.push(array.slice(i, i + chunkSize));
    }
    return chunks;
  }

  private updateMetrics(batchLatencyMs: number, batchSize: number): void {
    const totalBatches = this.metrics.totalBatches;
    const totalOperations = this.metrics.totalOperations;

    // Update average batch latency
    this.metrics.averageBatchLatencyMs =
      ((this.metrics.averageBatchLatencyMs * (totalBatches - 1)) + batchLatencyMs) / totalBatches;

    // Update average operation latency
    this.metrics.averageOperationLatencyMs =
      (this.metrics.averageOperationLatencyMs * (totalOperations - batchSize) + batchLatencyMs) / totalOperations;

    // Update pipeline efficiency (operations per batch)
    this.metrics.pipelineEfficiency = batchSize / (batchLatencyMs || 1);

    // Update connection pool utilization
    this.metrics.connectionPoolUtilization =
      this.connectionPool.length > 0 ?
        (this.connectionPool.length - this.availableConnections.length) / this.connectionPool.length : 0;
  }
}

// =============================================================================
// Factory Functions and Utilities
// =============================================================================

/**
 * Creates a Redis operations optimizer
 */
export function createRedisOperationsOptimizer(
  redis: Redis | PooledRedisClient,
  options?: OptimizerOptions
): RedisOperationsOptimizer {
  return new RedisOperationsOptimizer(redis, options);
}

/**
 * High-performance Redis client wrapper
 */
export class OptimizedRedisClient {
  private optimizer: RedisOperationsOptimizer;

  constructor(redis: Redis | PooledRedisClient, options?: OptimizerOptions) {
    this.optimizer = new RedisOperationsOptimizer(redis, options);
  }

  // Proxy optimized methods
  async get(key: string): Promise<string | null> {
    return this.optimizer.get(key);
  }

  async set(key: string, value: string, ...args: any[]): Promise<'OK' | null> {
    return this.optimizer.set(key, value as any, ...args);
  }

  async setex(key: string, seconds: number, value: string): Promise<'OK' | null> {
    return this.optimizer.setex(key, seconds, value);
  }

  async del(key: string | string[]): Promise<number> {
    return this.optimizer.del(key);
  }

  async mget(keys: string[]): Promise<(string | null)[]> {
    return this.optimizer.mget(keys);
  }

  async mset(keyValuePairs: Record<string, string>): Promise<'OK'> {
    return this.optimizer.mset(keyValuePairs);
  }

  async hget(key: string, field: string): Promise<string | null> {
    return this.optimizer.hget(key, field);
  }

  async hset(key: string, field: string, value: string): Promise<number> {
    return this.optimizer.hset(key, field, value);
  }

  async hgetall(key: string): Promise<Record<string, string>> {
    return this.optimizer.hgetall(key);
  }

  async hmget(key: string, fields: string[]): Promise<(string | null)[]> {
    return this.optimizer.hmget(key, fields);
  }

  async hmset(key: string, data: Record<string, string>): Promise<'OK' | null> {
    return this.optimizer.hmset(key, data);
  }

  async incr(key: string): Promise<number> {
    return this.optimizer.incr(key);
  }

  async incrby(key: string, increment: number): Promise<number> {
    return this.optimizer.incrby(key, increment);
  }

  getMetrics(): OperationMetrics {
    return this.optimizer.getMetrics();
  }

  async flush(): Promise<void> {
    return this.optimizer.flush();
  }

  async close(): Promise<void> {
    return this.optimizer.close();
  }
}

// =============================================================================
// Custom Error Class
// =============================================================================

export class RedisOptimizationError extends IngestionError {
  constructor(message: string, code: string, details?: any) {
    super(message, code, details);
    this.name = 'RedisOptimizationError';
  }
}

// =============================================================================
// Export
// =============================================================================

export default {
  RedisOperationsOptimizer,
  createRedisOperationsOptimizer,
  OptimizedRedisClient,
  RedisOptimizationError,
};
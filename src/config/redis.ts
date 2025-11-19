/**
 * Redis configuration and connection management with proper connection pooling
 * Provides production-ready Redis connection management with resource limits and monitoring
 */

import Redis from 'ioredis';
import { createRedisConfig } from './env';
import { RedisConfig } from '../types';
import { logger } from '../utils/logger';

// Connection pool configuration
interface PoolConfig {
  maxConnections: number;
  minConnections: number;
  acquireTimeoutMillis: number;
  createTimeoutMillis: number;
  destroyTimeoutMillis: number;
  idleTimeoutMillis: number;
  reapIntervalMillis: number;
  createRetryIntervalMillis: number;
}

const DEFAULT_POOL_CONFIGS: Record<string, PoolConfig> = {
  bullmq: {
    maxConnections: 20,
    minConnections: 2,
    acquireTimeoutMillis: 10000,
    createTimeoutMillis: 30000,
    destroyTimeoutMillis: 5000,
    idleTimeoutMillis: 30000,
    reapIntervalMillis: 1000,
    createRetryIntervalMillis: 200,
  },
  cache: {
    maxConnections: 10,
    minConnections: 1,
    acquireTimeoutMillis: 5000,
    createTimeoutMillis: 15000,
    destroyTimeoutMillis: 3000,
    idleTimeoutMillis: 60000,
    reapIntervalMillis: 1000,
    createRetryIntervalMillis: 100,
  },
  general: {
    maxConnections: 15,
    minConnections: 2,
    acquireTimeoutMillis: 8000,
    createTimeoutMillis: 20000,
    destroyTimeoutMillis: 4000,
    idleTimeoutMillis: 45000,
    reapIntervalMillis: 1000,
    createRetryIntervalMillis: 150,
  },
};

/**
 * Connection pool class for managing Redis connections
 */
class RedisConnectionPool {
  private connections: Redis[] = [];
  private available: Redis[] = [];
  private waiting: Array<{
    resolve: (connection: Redis) => void;
    reject: (error: Error) => void;
    timestamp: number;
  }> = [];
  private config: PoolConfig;
  private baseConfig: RedisConfig;
  private isClosing = false;
  private reapingTimer: NodeJS.Timeout | null = null;

  constructor(config: PoolConfig, baseConfig: RedisConfig) {
    this.config = config;
    this.baseConfig = baseConfig;
    this.startReaping();
  }

  /**
   * Acquires a connection from the pool
   */
  async acquire(): Promise<Redis> {
    if (this.isClosing) {
      throw new Error('Pool is closing');
    }

    // Return available connection if any
    if (this.available.length > 0) {
      const connection = this.available.pop()!;
      this.connections.push(connection);
      return connection;
    }

    // Create new connection if under max limit
    if (this.connections.length < this.config.maxConnections) {
      try {
        const connection = await this.createConnection();
        this.connections.push(connection);
        return connection;
      } catch (error) {
        throw new Error(`Failed to create Redis connection: ${error instanceof Error ? error.message : 'Unknown error'}`);
      }
    }

    // Wait for available connection
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        const index = this.waiting.findIndex(w => w.resolve === resolve);
        if (index !== -1) {
          this.waiting.splice(index, 1);
        }
        reject(new Error(`Connection acquire timeout after ${this.config.acquireTimeoutMillis}ms`));
      }, this.config.acquireTimeoutMillis);

      this.waiting.push({
        resolve: (connection) => {
          clearTimeout(timeout);
          resolve(connection);
        },
        reject: (error) => {
          clearTimeout(timeout);
          reject(error);
        },
        timestamp: Date.now(),
      });
    });
  }

  /**
   * Releases a connection back to the pool
   */
  release(connection: Redis): void {
    if (this.isClosing) {
      this.destroyConnection(connection);
      return;
    }

    const index = this.connections.indexOf(connection);
    if (index === -1) {
      return; // Connection not from this pool
    }

    this.connections.splice(index, 1);
    this.available.push(connection);

    // Fulfill waiting requests
    if (this.waiting.length > 0) {
      const waiter = this.waiting.shift()!;
      this.connections.push(connection);
      waiter.resolve(connection);
    }
  }

  /**
   * Creates a new Redis connection
   */
  private async createConnection(): Promise<Redis> {
    return new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        reject(new Error(`Connection creation timeout after ${this.config.createTimeoutMillis}ms`));
      }, this.config.createTimeoutMillis);

      const redis = new Redis({
        host: this.baseConfig.host,
        port: this.baseConfig.port,
        password: this.baseConfig.password,
        db: this.baseConfig.db,
        maxRetriesPerRequest: this.baseConfig.maxRetriesPerRequest,
        lazyConnect: this.baseConfig.lazyConnect,
        keepAlive: this.baseConfig.keepAlive,
        family: this.baseConfig.family,

        // Connection settings for production
        connectTimeout: 10000,
        commandTimeout: 5000,
        enableReadyCheck: true,

        // Reconnection strategy with exponential backoff
        retryStrategy: (times: number) => {
          if (times > 10) {
            return null; // Stop retrying after 10 attempts
          }
          const delay = Math.min(times * 1000, 30000);
          return delay;
        },

        // Pool settings
        enableOfflineQueue: true,
        enableAutoPipelining: true,

        // Health check (replaced healthCheckInterval in newer ioredis versions)
        // Note: ioredis handles connection health automatically

        // Error handling
        showFriendlyErrorStack: process.env.NODE_ENV === 'development',
        // TLS configuration
        tls: process.env.REDIS_TLS === 'true' ? {
          rejectUnauthorized: process.env.REDIS_TLS_REJECT_UNAUTHORIZED !== 'false',
        } : undefined,
      });

      redis.on('connect', () => {
        clearTimeout(timeout);
        resolve(redis);
      });

      redis.on('error', (error) => {
        clearTimeout(timeout);
        reject(error);
      });

      // Start connection
      redis.connect().catch((error) => {
        clearTimeout(timeout);
        reject(error);
      });
    });
  }

  /**
   * Destroys a Redis connection
   */
  private async destroyConnection(connection: Redis): Promise<void> {
    try {
      await connection.quit();
    } catch (error) {
      // Force disconnect if graceful shutdown fails
      connection.disconnect();
    }
  }

  /**
   * Starts the reaping process for idle connections
   */
  private startReaping(): void {
    this.reapingTimer = setInterval(() => {
      this.reapIdleConnections();
    }, this.config.reapIntervalMillis);
  }

  /**
   * Reaps idle connections that exceed the minimum threshold
   */
  private reapIdleConnections(): void {
    const totalConnections = this.connections.length + this.available.length;
    const idleToReap = Math.max(0, this.available.length - this.config.minConnections);

    if (idleToReap > 0 && totalConnections > this.config.minConnections) {
      const connectionsToReap = this.available.splice(0, idleToReap);
      connectionsToReap.forEach(connection => {
        this.destroyConnection(connection);
      });
    }
  }

  /**
   * Gets pool statistics
   */
  getStats(): {
    totalConnections: number;
    activeConnections: number;
    availableConnections: number;
    waitingRequests: number;
  } {
    return {
      totalConnections: this.connections.length + this.available.length,
      activeConnections: this.connections.length,
      availableConnections: this.available.length,
      waitingRequests: this.waiting.length,
    };
  }

  /**
   * Closes all connections in the pool
   */
  async close(): Promise<void> {
    if (this.isClosing) {
      return;
    }

    this.isClosing = true;

    // Stop reaping
    if (this.reapingTimer) {
      clearInterval(this.reapingTimer);
      this.reapingTimer = null;
    }

    // Reject all waiting requests
    this.waiting.forEach(waiter => {
      waiter.reject(new Error('Pool is closing'));
    });
    this.waiting = [];

    // Close all connections
    const allConnections = [...this.connections, ...this.available];
    await Promise.allSettled(
      allConnections.map(connection => this.destroyConnection(connection))
    );

    this.connections = [];
    this.available = [];
    this.isClosing = false;
  }
}

/**
 * Creates a Redis instance with production-ready configuration (legacy, for backward compatibility)
 */
export function createRedisClient(config?: Partial<RedisConfig>): Redis {
  const defaultConfig = createRedisConfig();
  const redisConfig: RedisConfig = { ...defaultConfig, ...config };

  return new Redis({
    host: redisConfig.host,
    port: redisConfig.port,
    password: redisConfig.password,
    db: redisConfig.db,
    maxRetriesPerRequest: redisConfig.maxRetriesPerRequest,
    lazyConnect: redisConfig.lazyConnect,
    keepAlive: redisConfig.keepAlive,
    family: redisConfig.family,

    // Connection settings for production
    connectTimeout: 10000,
    commandTimeout: 5000,
    enableReadyCheck: true,

    // Reconnection strategy with exponential backoff
    retryStrategy: (times: number) => {
      if (times > 10) {
        return null; // Stop retrying after 10 attempts
      }
      const delay = Math.min(times * 1000, 30000);
      return delay;
    },

    // Pool settings
    enableOfflineQueue: true,
    enableAutoPipelining: true,

    // Health check (removed healthCheckInterval as it's not supported in ioredis v5)
    // ioredis handles connection health automatically

    // Error handling
    showFriendlyErrorStack: process.env.NODE_ENV === 'development',

    // TLS configuration
    tls: process.env.REDIS_TLS === 'true' ? {
      rejectUnauthorized: process.env.REDIS_TLS_REJECT_UNAUTHORIZED !== 'false',
    } : undefined,
  });
}

/**
 * Creates a pooled Redis client for BullMQ with optimized settings
 */
export function createBullMQRedisClient(config?: Partial<RedisConfig>): PooledRedisClient {
  const redisConfig = { ...createRedisConfig(), ...config };
  const pool = new RedisConnectionPool(DEFAULT_POOL_CONFIGS.bullmq, redisConfig);
  return new PooledRedisClient(pool);
}

/**
 * Creates a pooled Redis client for caching operations
 */
export function createCacheRedisClient(config?: Partial<RedisConfig>): PooledRedisClient {
  const redisConfig = { ...createRedisConfig(), ...config };
  const pool = new RedisConnectionPool(DEFAULT_POOL_CONFIGS.cache, redisConfig);
  return new PooledRedisClient(pool);
}

/**
 * Creates a pooled Redis client for general operations
 */
export function createGeneralRedisClient(config?: Partial<RedisConfig>): PooledRedisClient {
  const redisConfig = { ...createRedisConfig(), ...config };
  const pool = new RedisConnectionPool(DEFAULT_POOL_CONFIGS.general, redisConfig);
  return new PooledRedisClient(pool);
}

/**
 * Pooled Redis client wrapper that handles connection acquisition and release
 */
class PooledRedisClient {
  private pool: RedisConnectionPool;
  private connection: Redis | null = null;

  constructor(pool: RedisConnectionPool) {
    this.pool = pool;
  }

  /**
   * Gets a Redis connection from the pool
   */
  async getConnection(): Promise<Redis> {
    if (!this.connection) {
      this.connection = await this.pool.acquire();
    }
    return this.connection;
  }

  /**
   * Generic Redis command execution with automatic connection management
   */
  async executeCommand<T = any>(command: string, ...args: any[]): Promise<T> {
    const connection = await this.getConnection();
    return connection.call(command, ...args) as Promise<T>;
  }

  // Proxy Redis methods for common operations
  async get(key: string): Promise<string | null> {
    const connection = await this.getConnection();
    return connection.get(key);
  }

  async set(key: string, value: string, ...args: any[]): Promise<'OK' | null> {
    const connection = await this.getConnection();
    return connection.set(key, value, ...args);
  }

  async setex(key: string, seconds: number, value: string): Promise<'OK' | null> {
    const connection = await this.getConnection();
    return connection.setex(key, seconds, value);
  }

  async del(key: string | string[]): Promise<number> {
    const connection = await this.getConnection();
    return connection.del(...(Array.isArray(key) ? key : [key]));
  }

  async exists(key: string): Promise<number> {
    const connection = await this.getConnection();
    return connection.exists(key);
  }

  async expire(key: string, seconds: number): Promise<number> {
    const connection = await this.getConnection();
    return connection.expire(key, seconds);
  }

  async ttl(key: string): Promise<number> {
    const connection = await this.getConnection();
    return connection.ttl(key);
  }

  async hget(key: string, field: string): Promise<string | null> {
    const connection = await this.getConnection();
    return connection.hget(key, field);
  }

  async hset(key: string, field: string, value: string): Promise<number> {
    const connection = await this.getConnection();
    return connection.hset(key, field, value);
  }

  async hgetall(key: string): Promise<Record<string, string>> {
    const connection = await this.getConnection();
    return connection.hgetall(key);
  }

  async hmset(key: string, data: Record<string, string>): Promise<'OK' | null> {
    const connection = await this.getConnection();
    return connection.hmset(key, data);
  }

  async hdel(key: string, field: string): Promise<number> {
    const connection = await this.getConnection();
    return connection.hdel(key, field);
  }

  async incr(key: string): Promise<number> {
    const connection = await this.getConnection();
    return connection.incr(key);
  }

  async incrby(key: string, increment: number): Promise<number> {
    const connection = await this.getConnection();
    return connection.incrby(key, increment);
  }

  async decr(key: string): Promise<number> {
    const connection = await this.getConnection();
    return connection.decr(key);
  }

  async decrby(key: string, increment: number): Promise<number> {
    const connection = await this.getConnection();
    return connection.decrby(key, increment);
  }

  async lpush(key: string, ...elements: string[]): Promise<number> {
    const connection = await this.getConnection();
    return connection.lpush(key, ...elements);
  }

  async rpush(key: string, ...elements: string[]): Promise<number> {
    const connection = await this.getConnection();
    return connection.rpush(key, ...elements);
  }

  async lpop(key: string): Promise<string | null> {
    const connection = await this.getConnection();
    return connection.lpop(key);
  }

  async rpop(key: string): Promise<string | null> {
    const connection = await this.getConnection();
    return connection.rpop(key);
  }

  async llen(key: string): Promise<number> {
    const connection = await this.getConnection();
    return connection.llen(key);
  }

  async lrange(key: string, start: number, stop: number): Promise<string[]> {
    const connection = await this.getConnection();
    return connection.lrange(key, start, stop);
  }

  async ping(): Promise<string> {
    const connection = await this.getConnection();
    return connection.ping();
  }

  /**
   * @deprecated Use SCAN operations instead to avoid blocking Redis
   * This method is deprecated and will be removed in a future version
   */
  async keys(pattern: string): Promise<string[]> {
    logger.warn('Redis KEYS command detected - this blocks Redis server. Use SCAN operations instead.', {
      pattern,
      suggestion: 'Use redis-cleanup.ts utilities for non-blocking key operations',
    });

    // Still allow the operation for backward compatibility but warn
    const connection = await this.getConnection();
    return connection.keys(pattern);
  }

  /**
   * Non-blocking SCAN operation for key discovery
   */
  async scan(
    cursor: string | number = '0',
    pattern?: string,
    count?: number
  ): Promise<[string, string[]]> {
    const connection = await this.getConnection();

    let args: any[] = [cursor];
    if (pattern) {
      args.push('MATCH', pattern);
    }
    if (count) {
      args.push('COUNT', count);
    }

    return connection.scan(args[0], ...args.slice(1));
  }

  /**
   * Scan all keys matching pattern (non-blocking alternative to KEYS)
   */
  async scanAll(
    pattern: string,
    options: { batchSize?: number; onBatch?: (keys: string[]) => void } = {}
  ): Promise<string[]> {
    const batchSize = options.batchSize || 100;
    const allKeys: string[] = [];
    let cursor = '0';

    do {
      const [nextCursor, keys] = await this.scan(cursor, pattern, batchSize);
      cursor = nextCursor;
      allKeys.push(...keys);

      if (options.onBatch) {
        options.onBatch(keys);
      }

      // Small delay to be gentle on Redis
      if (cursor !== '0') {
        await new Promise(resolve => setTimeout(resolve, 1));
      }
    } while (cursor !== '0');

    return allKeys;
  }

  async flushdb(): Promise<'OK'> {
    const connection = await this.getConnection();
    return connection.flushdb();
  }

  async eval(script: string, numKeys: number, ...args: string[]): Promise<any> {
    const connection = await this.getConnection();
    return connection.eval(script, numKeys, ...args);
  }

  /**
   * Gets the raw Redis connection for advanced operations
   * Note: Use this sparingly as it bypasses pool management
   */
  async getRawConnection(): Promise<Redis> {
    return this.getConnection();
  }

  /**
   * Gets pool statistics
   */
  getPoolStats(): {
    totalConnections: number;
    activeConnections: number;
    availableConnections: number;
    waitingRequests: number;
  } {
    return this.pool.getStats();
  }

  /**
   * Closes the pooled client and releases connections
   */
  async close(): Promise<void> {
    if (this.connection) {
      this.pool.release(this.connection);
      this.connection = null;
    }
  }
}

// Export PooledRedisClient type for external use
export { PooledRedisClient };

/**
 * Manages multiple Redis connection pools
 */
export class RedisConnectionManager {
  private pools: Map<string, RedisConnectionPool> = new Map();
  private clients: Map<string, PooledRedisClient> = new Map();
  private isShuttingDown = false;

  /**
   * Gets or creates a pooled Redis connection with the given name and configuration
   */
  getPooledConnection(
    name: string,
    config?: Partial<RedisConfig>,
    poolType: 'bullmq' | 'cache' | 'general' = 'general'
  ): PooledRedisClient {
    if (this.clients.has(name)) {
      return this.clients.get(name)!;
    }

    const redisConfig = { ...createRedisConfig(), ...config };
    const poolConfig = DEFAULT_POOL_CONFIGS[poolType];
    const pool = new RedisConnectionPool(poolConfig, redisConfig);
    const client = new PooledRedisClient(pool);

    this.pools.set(name, pool);
    this.clients.set(name, client);

    return client;
  }

  /**
   * Gets the BullMQ Redis connection pool
   */
  getBullMQConnection(config?: Partial<RedisConfig>): PooledRedisClient {
    return this.getPooledConnection('bullmq', config, 'bullmq');
  }

  /**
   * Gets the cache Redis connection pool
   */
  getCacheConnection(config?: Partial<RedisConfig>): PooledRedisClient {
    return this.getPooledConnection('cache', config, 'cache');
  }

  /**
   * Gets a general-purpose Redis connection pool
   */
  getGeneralConnection(config?: Partial<RedisConfig>): PooledRedisClient {
    return this.getPooledConnection('general', config, 'general');
  }

  /**
   * Gets a raw Redis connection (for backward compatibility)
   * @deprecated Use getPooledConnection instead
   */
  getConnection(
    name: string,
    config?: Partial<RedisConfig>,
    factory?: (config?: Partial<RedisConfig>) => Redis
  ): Redis {
    console.warn(`RedisConnectionManager.getConnection() is deprecated. Use getPooledConnection() instead.`);

    if (factory) {
      return factory(config);
    }
    return createRedisClient(config);
  }

  /**
   * Closes a specific Redis connection pool
   */
  async closeConnection(name: string): Promise<void> {
    const client = this.clients.get(name);
    const pool = this.pools.get(name);

    if (client) {
      await client.close();
      this.clients.delete(name);
    }

    if (pool) {
      await pool.close();
      this.pools.delete(name);
    }
  }

  /**
   * Closes all Redis connection pools
   */
  async closeAllConnections(): Promise<void> {
    if (this.isShuttingDown) {
      return;
    }

    this.isShuttingDown = true;

    const closePromises = [
      ...Array.from(this.clients.entries()).map(async ([name, client]) => {
        try {
          await client.close();
          console.log(`Redis client '${name}' closed gracefully`);
        } catch (error) {
          console.error(`Error closing Redis client '${name}':`, error);
        }
      }),
      ...Array.from(this.pools.entries()).map(async ([name, pool]) => {
        try {
          await pool.close();
          console.log(`Redis pool '${name}' closed gracefully`);
        } catch (error) {
          console.error(`Error closing Redis pool '${name}':`, error);
        }
      }),
    ];

    await Promise.allSettled(closePromises);
    this.clients.clear();
    this.pools.clear();
    this.isShuttingDown = false;
  }

  /**
   * Gets connection pool status for monitoring
   */
  getConnectionStatus(): Record<string, {
    poolStats: {
      totalConnections: number;
      activeConnections: number;
      availableConnections: number;
      waitingRequests: number;
    };
    healthy: boolean;
  }> {
    const status: Record<string, any> = {};

    this.clients.forEach((client, name) => {
      const poolStats = client.getPoolStats();
      status[name] = {
        poolStats,
        healthy: poolStats.activeConnections > 0 || poolStats.availableConnections > 0,
      };
    });

    return status;
  }

  /**
   * Pings all connections to check health
   */
  async pingAllConnections(): Promise<Record<string, boolean>> {
    const results: Record<string, boolean> = {};

    const pingPromises = Array.from(this.clients.entries()).map(
      async ([name, client]) => {
        try {
          const result = await client.ping();
          results[name] = result === 'PONG';
        } catch (error) {
          results[name] = false;
        }
      }
    );

    await Promise.allSettled(pingPromises);
    return results;
  }

  /**
   * Gets detailed pool statistics for monitoring
   */
  getDetailedStats(): Record<string, {
    poolStats: {
      totalConnections: number;
      activeConnections: number;
      availableConnections: number;
      waitingRequests: number;
    };
    config: {
      maxConnections: number;
      minConnections: number;
      acquireTimeoutMillis: number;
      createTimeoutMillis: number;
    };
  }> {
    const stats: Record<string, any> = {};

    this.clients.forEach((client, name) => {
      const poolStats = client.getPoolStats();
      let config = { maxConnections: 0, minConnections: 0, acquireTimeoutMillis: 0, createTimeoutMillis: 0 };

      if (name === 'bullmq') {
        config = DEFAULT_POOL_CONFIGS.bullmq;
      } else if (name === 'cache') {
        config = DEFAULT_POOL_CONFIGS.cache;
      } else {
        config = DEFAULT_POOL_CONFIGS.general;
      }

      stats[name] = {
        poolStats,
        config,
      };
    });

    return stats;
  }
}

// Global connection manager instance
export const redisManager = new RedisConnectionManager();

/**
 * Redis connection health monitoring and metrics
 */
export class RedisHealthMonitor {
  private monitoringInterval: NodeJS.Timeout | null = null;
  private isMonitoring = false;
  private healthStats = {
    totalChecks: 0,
    healthyChecks: 0,
    failedChecks: 0,
    lastCheckTime: null as Date | null,
    lastError: null as string | null,
    connectionStats: {} as Record<string, any>,
  };

  constructor(private manager: RedisConnectionManager) {}

  /**
   * Starts health monitoring
   */
  startMonitoring(intervalMs: number = 30000): void {
    if (this.isMonitoring) {
      return;
    }

    this.isMonitoring = true;
    console.log(`Starting Redis health monitoring with ${intervalMs}ms interval`);

    this.monitoringInterval = setInterval(async () => {
      await this.performHealthCheck();
    }, intervalMs);

    // Initial health check
    this.performHealthCheck().catch(error => {
      console.error('Initial Redis health check failed:', error);
    });
  }

  /**
   * Stops health monitoring
   */
  stopMonitoring(): void {
    if (!this.isMonitoring) {
      return;
    }

    this.isMonitoring = false;
    if (this.monitoringInterval) {
      clearInterval(this.monitoringInterval);
      this.monitoringInterval = null;
    }

    console.log('Redis health monitoring stopped');
  }

  /**
   * Performs a comprehensive health check
   */
  async performHealthCheck(): Promise<{
    healthy: boolean;
    details: Record<string, any>;
    timestamp: Date;
  }> {
    const startTime = Date.now();
    this.healthStats.totalChecks++;

    try {
      const connectionStatus = this.manager.getConnectionStatus();
      const pingResults = await this.manager.pingAllConnections();
      const detailedStats = this.manager.getDetailedStats();

      const healthy = Object.values(pingResults).every(result => result);
      const latency = Date.now() - startTime;

      const healthDetails = {
        healthy,
        details: {
          latency,
          connectionStatus,
          pingResults,
          detailedStats,
        },
        timestamp: new Date(),
      };

      if (healthy) {
        this.healthStats.healthyChecks++;
        this.healthStats.lastError = null;
      } else {
        this.healthStats.failedChecks++;
        this.healthStats.lastError = 'One or more Redis connections failed health check';
      }

      this.healthStats.lastCheckTime = new Date();
      this.healthStats.connectionStats = connectionStatus;

      // Log warnings for unhealthy connections
      Object.entries(pingResults).forEach(([name, isHealthy]) => {
        if (!isHealthy) {
          console.warn(`Redis connection '${name}' is unhealthy`);
        }
      });

      return healthDetails;

    } catch (error) {
      this.healthStats.failedChecks++;
      this.healthStats.lastError = error instanceof Error ? error.message : 'Unknown error';
      this.healthStats.lastCheckTime = new Date();

      const healthDetails = {
        healthy: false,
        details: {
          error: this.healthStats.lastError,
          latency: Date.now() - startTime,
        },
        timestamp: new Date(),
      };

      console.error('Redis health check failed:', error);
      return healthDetails;
    }
  }

  /**
   * Gets current health statistics
   */
  getHealthStats(): {
    totalChecks: number;
    healthyChecks: number;
    failedChecks: number;
    successRate: number;
    lastCheckTime: Date | null;
    lastError: string | null;
    connectionStats: Record<string, any>;
    isMonitoring: boolean;
  } {
    const successRate = this.healthStats.totalChecks > 0
      ? (this.healthStats.healthyChecks / this.healthStats.totalChecks) * 100
      : 0;

    return {
      ...this.healthStats,
      successRate,
      isMonitoring: this.isMonitoring,
    };
  }

  /**
   * Gets health check result suitable for API responses
   */
  getHealthStatus(): {
    status: 'healthy' | 'unhealthy' | 'unknown';
    details: any;
    lastCheck: Date | null;
  } {
    if (!this.isMonitoring || this.healthStats.lastCheckTime === null) {
      return {
        status: 'unknown',
        details: 'Health monitoring not active',
        lastCheck: null,
      };
    }

    const successRate = this.healthStats.totalChecks > 0
      ? (this.healthStats.healthyChecks / this.healthStats.totalChecks) * 100
      : 0;

    return {
      status: successRate >= 95 ? 'healthy' : 'unhealthy',
      details: {
        successRate: Math.round(successRate * 100) / 100,
        totalChecks: this.healthStats.totalChecks,
        failedChecks: this.healthStats.failedChecks,
        lastError: this.healthStats.lastError,
        connectionStats: this.healthStats.connectionStats,
      },
      lastCheck: this.healthStats.lastCheckTime,
    };
  }

  /**
   * Restarts unhealthy connections
   */
  async restartUnhealthyConnections(): Promise<void> {
    console.log('Checking for unhealthy Redis connections...');

    try {
      const pingResults = await this.manager.pingAllConnections();
      const unhealthyConnections = Object.entries(pingResults)
        .filter(([_, isHealthy]) => !isHealthy)
        .map(([name]) => name);

      if (unhealthyConnections.length > 0) {
        console.log(`Restarting unhealthy connections: ${unhealthyConnections.join(', ')}`);

        for (const connectionName of unhealthyConnections) {
          try {
            await this.manager.closeConnection(connectionName);
            console.log(`Closed unhealthy connection: ${connectionName}`);
          } catch (error) {
            console.error(`Failed to close connection ${connectionName}:`, error);
          }
        }

        console.log('Unhealthy connections restarted');
      } else {
        console.log('All Redis connections are healthy');
      }
    } catch (error) {
      console.error('Failed to restart unhealthy connections:', error);
    }
  }
}

// Global health monitor instance
export const redisHealthMonitor = new RedisHealthMonitor(redisManager);

/**
 * Graceful shutdown handler for Redis connections with health monitoring
 */
export function setupRedisGracefulShutdown(): void {
  const gracefulShutdown = async (signal: string): Promise<void> => {
    console.log(`Received ${signal}, shutting down Redis connections...`);

    try {
      // Stop health monitoring
      redisHealthMonitor.stopMonitoring();

      // Close all connections
      await redisManager.closeAllConnections();
      console.log('Redis connections closed successfully');
      process.exit(0);
    } catch (error) {
      console.error('Error during Redis shutdown:', error);
      process.exit(1);
    }
  };

  process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
  process.on('SIGINT', () => gracefulShutdown('SIGINT'));
  process.on('SIGUSR2', () => gracefulShutdown('SIGUSR2')); // For nodemon
}

/**
 * Automatic Redis connection recovery
 */
export function setupRedisAutoRecovery(): void {
  // Start health monitoring
  redisHealthMonitor.startMonitoring(30000); // Check every 30 seconds

  // Auto-recovery interval - check for and restart unhealthy connections
  setInterval(async () => {
    const healthStats = redisHealthMonitor.getHealthStats();

    // If success rate is below 90%, attempt recovery
    if (healthStats.successRate < 90 && healthStats.totalChecks > 5) {
      console.warn(`Redis health degraded (${healthStats.successRate.toFixed(1)}% success rate), attempting recovery...`);
      await redisHealthMonitor.restartUnhealthyConnections();
    }
  }, 60000); // Check every minute
}

/**
 * Health check utility for Redis connections
 */
export async function checkRedisHealth(
  connection: Redis | PooledRedisClient
): Promise<{ healthy: boolean; latency?: number; error?: string }> {
  try {
    const start = Date.now();
    const result = await connection.ping();
    const latency = Date.now() - start;

    return {
      healthy: result === 'PONG',
      latency,
    };
  } catch (error) {
    return {
      healthy: false,
      error: error instanceof Error ? error.message : 'Unknown error',
    };
  }
}

/**
 * Redis utilities for common operations
 * Works with both Redis and PooledRedisClient instances
 */
export const redisUtils = {
  /**
   * Sets a key with expiration
   */
  async setWithExpiry(
    redis: Redis | PooledRedisClient,
    key: string,
    value: string,
    ttlSeconds: number
  ): Promise<void> {
    await redis.setex(key, ttlSeconds, value);
  },

  /**
   * Gets and parses JSON value
   */
  async getJson<T = any>(redis: Redis | PooledRedisClient, key: string): Promise<T | null> {
    const value = await redis.get(key);
    if (!value) return null;

    try {
      return JSON.parse(value) as T;
    } catch (error) {
      console.error(`Error parsing JSON from Redis key ${key}:`, error);
      return null;
    }
  },

  /**
   * Sets JSON value with optional expiration
   */
  async setJson<T = any>(
    redis: Redis | PooledRedisClient,
    key: string,
    value: T,
    ttlSeconds?: number
  ): Promise<void> {
    const serialized = JSON.stringify(value);
    if (ttlSeconds) {
      await redis.setex(key, ttlSeconds, serialized);
    } else {
      await redis.set(key, serialized);
    }
  },

  /**
   * Atomic increment with max value
   */
  async incrementWithMax(
    redis: Redis | PooledRedisClient,
    key: string,
    increment: number = 1,
    max: number
  ): Promise<number> {
    const script = `
      local current = redis.call('GET', KEYS[1])
      if current == false then
        current = 0
      else
        current = tonumber(current)
      end

      local newValue = math.min(current + tonumber(ARGV[1]), tonumber(ARGV[2]))
      redis.call('SET', KEYS[1], newValue)
      return newValue
    `;

    return await redis.eval(script, 1, key, increment.toString(), max.toString()) as number;
  },

  /**
   * Distributed lock implementation
   */
  async acquireLock(
    redis: Redis | PooledRedisClient,
    lockKey: string,
    ttlSeconds: number = 30,
    retryDelayMs: number = 100,
    maxRetries: number = 10
  ): Promise<string | null> {
    const lockValue = `${Date.now()}-${Math.random()}`;

    for (let i = 0; i < maxRetries; i++) {
      const result = await redis.set(
        lockKey,
        lockValue,
        'PX',
        ttlSeconds * 1000,
        'NX'
      );

      if (result === 'OK') {
        return lockValue;
      }

      if (i < maxRetries - 1) {
        await new Promise(resolve => setTimeout(resolve, retryDelayMs));
      }
    }

    return null;
  },

  /**
   * Release distributed lock
   */
  async releaseLock(
    redis: Redis | PooledRedisClient,
    lockKey: string,
    lockValue: string
  ): Promise<boolean> {
    const script = `
      if redis.call('GET', KEYS[1]) == ARGV[1] then
        return redis.call('DEL', KEYS[1])
      else
        return 0
      end
    `;

    const result = await redis.eval(script, 1, lockKey, lockValue) as number;
    return result === 1;
  },

  /**
   * Helper method to work with raw Redis connection for advanced operations
   */
  async withRawConnection<T>(
    redis: Redis | PooledRedisClient,
    operation: (connection: Redis) => Promise<T>
  ): Promise<T> {
    if (redis instanceof Redis) {
      return operation(redis);
    } else {
      // PooledRedisClient - get raw connection
      const rawConnection = await redis.getRawConnection();
      return operation(rawConnection);
    }
  },
};

// Export default Redis client creator for backward compatibility
export default createRedisClient;
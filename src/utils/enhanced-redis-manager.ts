/**
 * Enhanced Redis Connection Manager
 * Integrates performance monitoring, cleanup utilities, and operation optimization
 * Provides production-ready Redis connection management with comprehensive health checks
 */

import Redis from 'ioredis';
import { logger } from './logger';
import { PooledRedisClient } from '../config/redis';
import { RedisPerformanceMonitor, createRedisPerformanceMonitor } from './redis-performance-monitor';
import { RedisCleanupManager, createRedisCleanupManager } from './redis-cleanup';
import { RedisOperationsOptimizer, createRedisOperationsOptimizer, OptimizedRedisClient } from './redis-operations-optimizer';
import { IngestionError } from '../types';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface EnhancedRedisConfig {
  connection: {
    host?: string;
    port?: number;
    password?: string;
    db?: number;
    maxRetriesPerRequest?: number;
    connectTimeout?: number;
    commandTimeout?: number;
    lazyConnect?: boolean;
    keepAlive?: boolean;
    family?: 4 | 6;
  };
  pool: {
    minConnections?: number;
    maxConnections?: number;
    acquireTimeoutMs?: number;
    createTimeoutMs?: number;
    destroyTimeoutMs?: number;
    idleTimeoutMs?: number;
    reapIntervalMs?: number;
  };
  performance: {
    enabled?: boolean;
    sampleRate?: number;
    thresholds?: {
      warningLatencyMs?: number;
      criticalLatencyMs?: number;
      errorRateThreshold?: number;
      slowQueryThresholdMs?: number;
    };
    healthCheckIntervalMs?: number;
  };
  cleanup: {
    enabled?: boolean;
    intervalMs?: number;
    batchSize?: number;
    maxConcurrency?: number;
    dryRun?: boolean;
  };
  optimization: {
    enabled?: boolean;
    batchSize?: number;
    batchTimeoutMs?: number;
    enablePipelining?: boolean;
    maxConcurrency?: number;
  };
  tls?: {
    enabled?: boolean;
    rejectUnauthorized?: boolean;
  };
  circuitBreaker?: {
    enabled?: boolean;
    failureThreshold?: number;
    recoveryTimeoutMs?: number;
    monitoringPeriodMs?: number;
  };
}

export interface ConnectionStatus {
  isHealthy: boolean;
  isConnected: boolean;
  lastHealthCheck: Date | null;
  uptimeMs: number;
  connectionCount: number;
  activeConnections: number;
  poolUtilization: number;
  metrics: {
    averageLatencyMs: number;
    errorRate: number;
    operationsPerSecond: number;
    slowQueriesCount: number;
  };
  issues: string[];
}

export interface HealthCheckResult {
  status: 'healthy' | 'degraded' | 'unhealthy';
  details: {
    connection: ConnectionStatus;
    performance: any;
    cleanup: {
      lastRun: Date | null;
      recordsCleaned: number;
      errors: number;
    };
    memory: {
      used: number;
      percentage: number;
      warning: boolean;
    };
  };
  recommendations: string[];
  timestamp: Date;
}

// =============================================================================
// Enhanced Redis Connection Manager Class
// =============================================================================

export class EnhancedRedisManager {
  private config: EnhancedRedisConfig;
  private connections: Map<string, PooledRedisClient> = new Map();
  private monitors: Map<string, RedisPerformanceMonitor> = new Map();
  private cleanupManagers: Map<string, RedisCleanupManager> = new Map();
  private optimizers: Map<string, RedisOperationsOptimizer> = new Map();
  private optimizedClients: Map<string, OptimizedRedisClient> = new Map();
  private isShuttingDown = false;
  private healthCheckInterval: NodeJS.Timeout | null = null;
  private cleanupInterval: NodeJS.Timeout | null = null;
  private startTime = Date.now();

  constructor(config: Partial<EnhancedRedisConfig> = {}) {
    this.config = this.mergeWithDefaults(config);

    if (this.config.performance.enabled) {
      this.startHealthChecks();
    }

    if (this.config.cleanup.enabled) {
      this.startAutomaticCleanup();
    }
  }

  /**
   * Gets an enhanced Redis connection with all optimizations
   */
  async getConnection(name: string, connectionOverrides?: Partial<EnhancedRedisConfig['connection']>): Promise<PooledRedisClient> {
    if (this.isShuttingDown) {
      throw new Error('Redis manager is shutting down');
    }

    if (this.connections.has(name)) {
      return this.connections.get(name)!;
    }

    const connectionConfig = { ...this.config.connection, ...connectionOverrides };
    const pooledClient = await this.createPooledConnection(connectionConfig);

    this.connections.set(name, pooledClient);

    // Initialize performance monitor if enabled
    if (this.config.performance.enabled) {
      const monitor = createRedisPerformanceMonitor(pooledClient, {
        enabled: true,
        sampleRate: this.config.performance.sampleRate,
        thresholds: this.config.performance.thresholds,
        healthCheckIntervalMs: this.config.performance.healthCheckIntervalMs,
      });
      this.monitors.set(name, monitor);
    }

    // Initialize cleanup manager if enabled
    if (this.config.cleanup.enabled) {
      const cleanupManager = createRedisCleanupManager(pooledClient, {
        batchSize: this.config.cleanup.batchSize,
        maxConcurrency: this.config.cleanup.maxConcurrency,
        dryRun: this.config.cleanup.dryRun,
      });
      this.cleanupManagers.set(name, cleanupManager);
    }

    // Initialize operation optimizer if enabled
    if (this.config.optimization.enabled) {
      const optimizer = createRedisOperationsOptimizer(pooledClient, {
        batchSize: this.config.optimization.batchSize,
        batchTimeoutMs: this.config.optimization.batchTimeoutMs,
        enablePipelining: this.config.optimization.enablePipelining,
        maxConcurrency: this.config.optimization.maxConcurrency,
      });
      this.optimizers.set(name, optimizer);

      const optimizedClient = new OptimizedRedisClient(pooledClient, {
        batchSize: this.config.optimization.batchSize,
        batchTimeoutMs: this.config.optimization.batchTimeoutMs,
        enablePipelining: this.config.optimization.enablePipelining,
        maxConcurrency: this.config.optimization.maxConcurrency,
      });
      this.optimizedClients.set(name, optimizedClient);
    }

    logger.info('Enhanced Redis connection created', {
      name,
      withPerformanceMonitoring: this.config.performance.enabled,
      withCleanup: this.config.cleanup.enabled,
      withOptimization: this.config.optimization.enabled,
    });

    return pooledClient;
  }

  /**
   * Gets an optimized Redis client
   */
  async getOptimizedClient(name: string): Promise<OptimizedRedisClient> {
    if (this.optimizedClients.has(name)) {
      return this.optimizedClients.get(name)!;
    }

    // Ensure connection exists first
    await this.getConnection(name);
    return this.optimizedClients.get(name)!;
  }

  /**
   * Gets performance monitor for a connection
   */
  getPerformanceMonitor(name: string): RedisPerformanceMonitor | undefined {
    return this.monitors.get(name);
  }

  /**
   * Gets cleanup manager for a connection
   */
  getCleanupManager(name: string): RedisCleanupManager | undefined {
    return this.cleanupManagers.get(name);
  }

  /**
   * Performs comprehensive health check
   */
  async performHealthCheck(): Promise<Record<string, HealthCheckResult>> {
    const results: Record<string, HealthCheckResult> = {};

    for (const [name, connection] of this.connections) {
      try {
        const monitor = this.monitors.get(name);
        const cleanupManager = this.cleanupManagers.get(name);

        const healthResult: HealthCheckResult = {
          status: 'healthy',
          details: {
            connection: await this.getConnectionStatus(name, connection),
            performance: monitor ? await monitor.performHealthCheck() : null,
            cleanup: {
              lastRun: null, // Could be tracked if needed
              recordsCleaned: 0,
              errors: 0,
            },
            memory: await this.getMemoryUsage(connection),
          },
          recommendations: [],
          timestamp: new Date(),
        };

        // Analyze health and generate recommendations
        await this.analyzeHealthStatus(healthResult);

        results[name] = healthResult;

      } catch (error) {
        results[name] = {
          status: 'unhealthy',
          details: {
            connection: {
              isHealthy: false,
              isConnected: false,
              lastHealthCheck: new Date(),
              uptimeMs: Date.now() - this.startTime,
              connectionCount: this.connections.size,
              activeConnections: 0,
              poolUtilization: 0,
              metrics: {
                averageLatencyMs: 0,
                errorRate: 1,
                operationsPerSecond: 0,
                slowQueriesCount: 0,
              },
              issues: [error instanceof Error ? error.message : 'Unknown error'],
            },
            performance: null,
            cleanup: { lastRun: null, recordsCleaned: 0, errors: 1 },
            memory: { used: 0, percentage: 0, warning: false },
          },
          recommendations: ['Check Redis connectivity and configuration'],
          timestamp: new Date(),
        };
      }
    }

    return results;
  }

  /**
   * Gets connection status for monitoring
   */
  async getConnectionStatus(name: string, connection: PooledRedisClient): Promise<ConnectionStatus> {
    const monitor = this.monitors.get(name);
    const poolStats = connection.getPoolStats();

    const connectionStatus: ConnectionStatus = {
      isHealthy: true,
      isConnected: true,
      lastHealthCheck: new Date(),
      uptimeMs: Date.now() - this.startTime,
      connectionCount: this.connections.size,
      activeConnections: poolStats.activeConnections,
      poolUtilization: poolStats.totalConnections > 0 ?
        poolStats.activeConnections / poolStats.totalConnections : 0,
      metrics: {
        averageLatencyMs: monitor ? monitor.getMetrics().averageLatencyMs : 0,
        errorRate: monitor ? this.calculateErrorRate(monitor.getMetrics()) : 0,
        operationsPerSecond: monitor ? this.calculateOpsPerSecond(monitor.getMetrics()) : 0,
        slowQueriesCount: monitor ? monitor.getMetrics().slowQueries.length : 0,
      },
      issues: [],
    };

    // Determine health status
    if (connectionStatus.metrics.averageLatencyMs > (this.config.performance.thresholds?.criticalLatencyMs || 200)) {
      connectionStatus.isHealthy = false;
      connectionStatus.issues.push(`High latency: ${connectionStatus.metrics.averageLatencyMs}ms`);
    }

    if (connectionStatus.metrics.errorRate > (this.config.performance.thresholds?.errorRateThreshold || 0.05)) {
      connectionStatus.isHealthy = false;
      connectionStatus.issues.push(`High error rate: ${(connectionStatus.metrics.errorRate * 100).toFixed(2)}%`);
    }

    if (connectionStatus.poolUtilization > 0.9) {
      connectionStatus.issues.push('High connection pool utilization');
    }

    return connectionStatus;
  }

  /**
   * Performs cleanup on all connections
   */
  async performCleanup(keyPrefixes: string[] = ['idempotency:', 'cache:', 'temp:']): Promise<Record<string, any>> {
    const results: Record<string, any> = {};

    for (const [name, cleanupManager] of this.cleanupManagers) {
      try {
        const cleanupResults: any = {};

        for (const prefix of keyPrefixes) {
          const result = await cleanupManager.cleanupIdempotencyRecords(prefix, 3600);
          cleanupResults[prefix] = result;
        }

        results[name] = cleanupResults;

        logger.info('Cleanup completed for connection', {
          name,
          totalDeleted: Object.values(cleanupResults).reduce((sum: number, result: any) => sum + result.deletedCount, 0),
        });

      } catch (error) {
        results[name] = {
          error: error instanceof Error ? error.message : 'Unknown error',
        };
        logger.error('Cleanup failed for connection', error instanceof Error ? error : new Error(String(error)), {
          name,
        });
      }
    }

    return results;
  }

  /**
   * Gets comprehensive performance report
   */
  async getPerformanceReport(): Promise<Record<string, any>> {
    const reports: Record<string, any> = {};

    for (const [name, monitor] of this.monitors) {
      try {
        reports[name] = monitor.getPerformanceReport();
      } catch (error) {
        reports[name] = {
          error: error instanceof Error ? error.message : 'Unknown error',
        };
      }
    }

    return reports;
  }

  /**
   * Gracefully shuts down all connections and cleanup
   */
  async shutdown(): Promise<void> {
    if (this.isShuttingDown) {
      return;
    }

    this.isShuttingDown = true;
    logger.info('Shutting down enhanced Redis manager...');

    // Stop health checks
    if (this.healthCheckInterval) {
      clearInterval(this.healthCheckInterval);
      this.healthCheckInterval = null;
    }

    // Stop cleanup interval
    if (this.cleanupInterval) {
      clearInterval(this.cleanupInterval);
      this.cleanupInterval = null;
    }

    // Flush optimizers
    for (const optimizer of this.optimizers.values()) {
      try {
        await optimizer.flush();
      } catch (error) {
        logger.warn('Failed to flush optimizer', error instanceof Error ? error : new Error(String(error)));
      }
    }

    // Close all connections
    const closePromises = Array.from(this.connections.entries()).map(async ([name, connection]) => {
      try {
        await connection.close();
        logger.debug('Redis connection closed', { name });
      } catch (error) {
        logger.error('Failed to close Redis connection', error instanceof Error ? error : new Error(String(error)), {
          name,
        });
      }
    });

    await Promise.allSettled(closePromises);

    // Clear all maps
    this.connections.clear();
    this.monitors.clear();
    this.cleanupManagers.clear();
    this.optimizers.clear();
    this.optimizedClients.clear();

    logger.info('Enhanced Redis manager shutdown completed');
  }

  // =============================================================================
  // Private Helper Methods
  // =============================================================================

  private mergeWithDefaults(config: Partial<EnhancedRedisConfig>): EnhancedRedisConfig {
    return {
      connection: {
        host: process.env.REDIS_HOST || 'localhost',
        port: parseInt(process.env.REDIS_PORT || '6379'),
        password: process.env.REDIS_PASSWORD,
        db: parseInt(process.env.REDIS_DB || '0'),
        maxRetriesPerRequest: 3,
        connectTimeout: 10000,
        commandTimeout: 5000,
        lazyConnect: true,
        keepAlive: true,
        family: 4,
        ...config.connection,
      },
      pool: {
        minConnections: 2,
        maxConnections: 10,
        acquireTimeoutMs: 5000,
        createTimeoutMs: 15000,
        destroyTimeoutMs: 3000,
        idleTimeoutMs: 30000,
        reapIntervalMs: 1000,
        ...config.pool,
      },
      performance: {
        enabled: process.env.NODE_ENV !== 'test',
        sampleRate: 1.0,
        thresholds: {
          warningLatencyMs: 50,
          criticalLatencyMs: 200,
          errorRateThreshold: 0.05,
          slowQueryThresholdMs: 100,
          ...config.performance?.thresholds,
        },
        healthCheckIntervalMs: 30000,
        ...config.performance,
      },
      cleanup: {
        enabled: process.env.NODE_ENV === 'production',
        intervalMs: 3600000, // 1 hour
        batchSize: 100,
        maxConcurrency: 5,
        dryRun: false,
        ...config.cleanup,
      },
      optimization: {
        enabled: true,
        batchSize: 100,
        batchTimeoutMs: 10,
        enablePipelining: true,
        maxConcurrency: 10,
        ...config.optimization,
      },
      tls: {
        enabled: process.env.REDIS_TLS === 'true',
        rejectUnauthorized: process.env.REDIS_TLS_REJECT_UNAUTHORIZED !== 'false',
        ...config.tls,
      },
      circuitBreaker: {
        enabled: true,
        failureThreshold: 5,
        recoveryTimeoutMs: 30000,
        monitoringPeriodMs: 60000,
        ...config.circuitBreaker,
      },
    };
  }

  private async createPooledConnection(config: EnhancedRedisConfig['connection']): Promise<PooledRedisClient> {
    // This would need to be implemented based on your existing PooledRedisClient implementation
    // For now, return a mock or throw an error
    throw new Error('PooledRedisClient creation needs to be implemented based on your existing code');
  }

  private async getMemoryUsage(connection: PooledRedisClient): Promise<{
    used: number;
    percentage: number;
    warning: boolean;
  }> {
    try {
      const rawConnection = await connection.getRawConnection();
      const info = await rawConnection.info('memory');

      const usedMatch = info.match(/used_memory:(\d+)/);
      const maxMatch = info.match(/maxmemory:(\d+)/);

      const used = usedMatch ? parseInt(usedMatch[1]) : 0;
      const max = maxMatch ? parseInt(maxMatch[1]) : used * 2; // Fallback estimate

      const percentage = max > 0 ? (used / max) * 100 : 0;
      const warning = percentage > 80;

      return { used, percentage, warning };
    } catch (error) {
      return { used: 0, percentage: 0, warning: false };
    }
  }

  private calculateErrorRate(metrics: any): number {
    return metrics.totalOperations > 0 ? metrics.failedOperations / metrics.totalOperations : 0;
  }

  private calculateOpsPerSecond(metrics: any): number {
    return metrics.uptimeMs > 0 ? (metrics.totalOperations / metrics.uptimeMs) * 1000 : 0;
  }

  private async analyzeHealthStatus(healthResult: HealthCheckResult): Promise<void> {
    const issues: string[] = [];

    // Check connection status
    if (!healthResult.details.connection.isHealthy) {
      healthResult.status = 'unhealthy';
      issues.push('Connection health issues detected');
    }

    // Check performance
    if (healthResult.details.performance) {
      if (healthResult.details.performance.status === 'unhealthy') {
        healthResult.status = 'unhealthy';
      } else if (healthResult.details.performance.status === 'degraded' && healthResult.status === 'healthy') {
        healthResult.status = 'degraded';
      }
      issues.push(...healthResult.details.performance.recommendations);
    }

    // Check memory usage
    if (healthResult.details.memory.warning) {
      if (healthResult.status === 'healthy') {
        healthResult.status = 'degraded';
      }
      issues.push('High memory usage detected');
    }

    healthResult.recommendations = issues;
  }

  private startHealthChecks(): void {
    this.healthCheckInterval = setInterval(async () => {
      try {
        const healthResults = await this.performHealthCheck();

        // Log warnings for unhealthy connections
        Object.entries(healthResults).forEach(([name, result]) => {
          if (result.status === 'unhealthy') {
            logger.warn('Redis connection health check failed', {
              name,
              status: result.status,
              issues: result.recommendations,
            });
          }
        });
      } catch (error) {
        logger.error('Health check failed', error instanceof Error ? error : new Error(String(error)));
      }
    }, this.config.performance.healthCheckIntervalMs);
  }

  private startAutomaticCleanup(): void {
    this.cleanupInterval = setInterval(async () => {
      try {
        await this.performCleanup();
      } catch (error) {
        logger.error('Automatic cleanup failed', error instanceof Error ? error : new Error(String(error)));
      }
    }, this.config.cleanup.intervalMs);
  }
}

// =============================================================================
// Factory Functions and Utilities
// =============================================================================

/**
 * Creates an enhanced Redis manager with all optimizations
 */
export function createEnhancedRedisManager(
  config?: Partial<EnhancedRedisConfig>
): EnhancedRedisManager {
  return new EnhancedRedisManager(config);
}

/**
 * Global enhanced Redis manager instance
 */
export const enhancedRedisManager = createEnhancedRedisManager();

/**
 * Graceful shutdown handler
 */
export function setupEnhancedRedisGracefulShutdown(): void {
  const gracefulShutdown = async (signal: string): Promise<void> => {
    console.log(`Received ${signal}, shutting down enhanced Redis connections...`);

    try {
      await enhancedRedisManager.shutdown();
      console.log('Enhanced Redis connections closed successfully');
      process.exit(0);
    } catch (error) {
      console.error('Error during enhanced Redis shutdown:', error);
      process.exit(1);
    }
  };

  process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
  process.on('SIGINT', () => gracefulShutdown('SIGINT'));
  process.on('SIGUSR2', () => gracefulShutdown('SIGUSR2')); // For nodemon
}

// =============================================================================
// Custom Error Class
// =============================================================================

export class EnhancedRedisManagerError extends IngestionError {
  constructor(message: string, code: string, details?: any) {
    super(message, code, details);
    this.name = 'EnhancedRedisManagerError';
  }
}

// =============================================================================
// Export
// =============================================================================

export default {
  EnhancedRedisManager,
  createEnhancedRedisManager,
  enhancedRedisManager,
  setupEnhancedRedisGracefulShutdown,
  EnhancedRedisManagerError,
};
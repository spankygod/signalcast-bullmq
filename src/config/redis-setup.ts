/**
 * Redis setup and initialization script
 * Initializes Redis connection pools, health monitoring, and auto-recovery
 */

import { setupRedisGracefulShutdown, setupRedisAutoRecovery, redisHealthMonitor, redisManager } from './redis';
import { getEnv } from './env';

/**
 * Initializes the Redis connection system
 * Call this during application startup
 */
export async function initializeRedis(): Promise<void> {
  const env = getEnv();

  console.log('Initializing Redis connection system...');
  console.log(`Redis: ${env.REDIS_HOST}:${env.REDIS_PORT}`);
  console.log(`Database: ${env.REDIS_DB}`);

  try {
    // Test initial connection
    const testConnection = redisManager.getGeneralConnection();
    const pingResult = await testConnection.ping();

    if (pingResult === 'PONG') {
      console.log('✅ Redis connection established successfully');
    } else {
      throw new Error('Redis ping failed');
    }

    // Get pool statistics
    const poolStats = testConnection.getPoolStats();
    console.log('📊 Redis pool statistics:', {
      totalConnections: poolStats.totalConnections,
      activeConnections: poolStats.activeConnections,
      availableConnections: poolStats.availableConnections,
      waitingRequests: poolStats.waitingRequests,
    });

    // Setup auto-recovery and health monitoring
    if (process.env.NODE_ENV === 'production') {
      setupRedisAutoRecovery();
      console.log('🔄 Redis auto-recovery enabled');
    }

    // Setup graceful shutdown handlers
    setupRedisGracefulShutdown();
    console.log('🛡️ Redis graceful shutdown handlers configured');

    console.log('✅ Redis connection system initialized successfully');

  } catch (error) {
    console.error('❌ Failed to initialize Redis connection system:', error);
    throw error;
  }
}

/**
 * Gets comprehensive Redis system status
 */
export async function getRedisSystemStatus(): Promise<{
  initialized: boolean;
  pools: Record<string, any>;
  health: {
    status: 'healthy' | 'unhealthy' | 'unknown';
    details: any;
    lastCheck: Date | null;
  };
  configuration: {
    host: string;
    port: number;
    db: number;
    maxRetries: number;
    environment: string;
  };
}> {
  const env = getEnv();
  const connectionStatus = redisManager.getConnectionStatus();
  const healthStatus = redisHealthMonitor.getHealthStatus();
  const healthStats = redisHealthMonitor.getHealthStats();

  return {
    initialized: Object.keys(connectionStatus).length > 0,
    pools: connectionStatus,
    health: healthStatus,
    configuration: {
      host: env.REDIS_HOST,
      port: env.REDIS_PORT,
      db: env.REDIS_DB,
      maxRetries: env.REDIS_MAX_RETRIES,
      environment: env.NODE_ENV,
    },
  };
}

/**
 * Gracefully shuts down the Redis connection system
 */
export async function shutdownRedis(): Promise<void> {
  console.log('Shutting down Redis connection system...');

  try {
    // Stop health monitoring
    redisHealthMonitor.stopMonitoring();

    // Close all connections
    await redisManager.closeAllConnections();

    console.log('✅ Redis connection system shutdown complete');
  } catch (error) {
    console.error('❌ Error during Redis shutdown:', error);
    throw error;
  }
}

/**
 * Redis system health check for load balancers and monitoring systems
 */
export async function healthCheck(): Promise<{
  status: 'healthy' | 'unhealthy';
  timestamp: Date;
  details: {
    redis: {
      connected: boolean;
      latency?: number;
      error?: string;
    };
    pools: Record<string, {
      healthy: boolean;
      connections: number;
      waiting: number;
    }>;
  };
}> {
  const startTime = Date.now();

  try {
    // Test Redis connectivity
    const testConnection = redisManager.getGeneralConnection();
    const pingResult = await testConnection.ping();
    const latency = Date.now() - startTime;

    const redisConnected = pingResult === 'PONG';
    const poolStatus = redisManager.getConnectionStatus();

    const details = {
      redis: {
        connected: redisConnected,
        latency: redisConnected ? latency : undefined,
        error: redisConnected ? undefined : 'Redis ping failed',
      },
      pools: Object.entries(poolStatus).reduce((acc, [name, status]) => {
        acc[name] = {
          healthy: status.healthy,
          connections: status.poolStats.totalConnections,
          waiting: status.poolStats.waitingRequests,
        };
        return acc;
      }, {} as Record<string, any>),
    };

    const allHealthy = redisConnected && Object.values(details.pools).every(pool => pool.healthy);

    return {
      status: allHealthy ? 'healthy' : 'unhealthy',
      timestamp: new Date(),
      details,
    };

  } catch (error) {
    return {
      status: 'unhealthy',
      timestamp: new Date(),
      details: {
        redis: {
          connected: false,
          error: error instanceof Error ? error.message : 'Unknown error',
        },
        pools: {},
      },
    };
  }
}

/**
 * Manually trigger Redis connection pool health check and recovery
 */
export async function triggerHealthCheckAndRecovery(): Promise<{
  healthCheck: any;
  recoveryActions: string[];
}> {
  console.log('🔍 Manual Redis health check triggered...');

  const recoveryActions: string[] = [];

  try {
    // Perform health check
    const healthCheck = await redisHealthMonitor.performHealthCheck();

    if (!healthCheck.healthy) {
      console.log('⚠️ Health issues detected, triggering recovery...');
      recoveryActions.push('Health issues detected');

      // Restart unhealthy connections
      await redisHealthMonitor.restartUnhealthyConnections();
      recoveryActions.push('Restarted unhealthy connections');

      // Verify recovery
      const verifyCheck = await redisHealthMonitor.performHealthCheck();
      if (verifyCheck.healthy) {
        recoveryActions.push('Recovery successful');
      } else {
        recoveryActions.push('Recovery incomplete - manual intervention may be required');
      }
    } else {
      recoveryActions.push('All connections healthy - no recovery needed');
    }

    return {
      healthCheck,
      recoveryActions,
    };

  } catch (error) {
    recoveryActions.push(`Health check failed: ${error instanceof Error ? error.message : 'Unknown error'}`);
    return {
      healthCheck: null,
      recoveryActions,
    };
  }
}

// Default export
export default {
  initializeRedis,
  getRedisSystemStatus,
  shutdownRedis,
  healthCheck,
  triggerHealthCheckAndRecovery,
};
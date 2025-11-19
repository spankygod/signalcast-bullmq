/**
 * Central configuration management
 * Exports all configuration modules and provides unified access to application settings
 */

// Export configuration creators and utilities
export {
  getEnv,
  validateRequiredEnv,
  createRedisConfig,
  createBullMQConfig,
  createApiConfig,
  createDatabaseConfig,
  createLoggingConfig,
  // createOpenAIConfig, // REMOVED - tables don't exist
  featureFlags,
  ingestionSettings,
  healthCheckConfig,
  metricsConfig,
  env,
} from './env';

// Import the types locally to avoid circular dependencies
import { getEnv, createRedisConfig, createBullMQConfig, createApiConfig, createDatabaseConfig, createLoggingConfig, /* createOpenAIConfig, */ featureFlags, ingestionSettings, healthCheckConfig, metricsConfig, validateRequiredEnv } from './env';
import { redisManager } from './redis';
import { queueManager, setupBullMQGracefulShutdown } from './bullmq';
import { setupRedisGracefulShutdown } from './redis';
import { initializeRedis, shutdownRedis } from './redis-setup';

// Export Redis configuration and management
export {
  createRedisClient,
  createBullMQRedisClient,
  createCacheRedisClient,
  createGeneralRedisClient,
  RedisConnectionManager,
  PooledRedisClient,
  redisManager,
  setupRedisGracefulShutdown,
  setupRedisAutoRecovery,
  checkRedisHealth,
  redisUtils,
  RedisHealthMonitor,
  redisHealthMonitor,
} from './redis';

// Export Redis setup and initialization utilities
export {
  initializeRedis,
  getRedisSystemStatus,
  shutdownRedis,
  healthCheck as redisHealthCheck,
  triggerHealthCheckAndRecovery,
} from './redis-setup';

// Export BullMQ configuration and management
export {
  getDefaultBullMQConfig,
  createQueue,
  createWorker,
  createQueueScheduler,
  QueueManager,
  queueManager,
  queueConfigs,
  queues,
  setupBullMQGracefulShutdown,
  jobUtils,
} from './bullmq';

// Re-export commonly used types for convenience
export type {
  RedisConfig,
  BullMQConfig,
  ApiConfig,
  DatabaseConfig,
  LoggingConfig,
} from '../types';

/**
 * Application configuration object
 * Provides a single point of access to all configuration
 */
export interface AppConfig {
  env: ReturnType<typeof getEnv>;
  redis: ReturnType<typeof createRedisConfig>;
  bullmq: ReturnType<typeof createBullMQConfig>;
  api: ReturnType<typeof createApiConfig>;
  database: ReturnType<typeof createDatabaseConfig>;
  logging: ReturnType<typeof createLoggingConfig>;
  // openai?: ReturnType<typeof createOpenAIConfig>; // REMOVED - tables don't exist
  features: typeof featureFlags;
  ingestion: typeof ingestionSettings;
  health: typeof healthCheckConfig;
  metrics: typeof metricsConfig;
}

/**
 * Gets the complete application configuration
 * This is the main entry point for all configuration needs
 */
export function getAppConfig(): AppConfig {
  const env = getEnv();

  return {
    env,
    redis: createRedisConfig(),
    bullmq: createBullMQConfig(),
    api: createApiConfig(),
    database: createDatabaseConfig(),
    logging: createLoggingConfig(),
    // ...(env.OPENAI_API_KEY && { openai: createOpenAIConfig() }), // REMOVED - tables don't exist
    features: featureFlags,
    ingestion: ingestionSettings,
    health: healthCheckConfig,
    metrics: metricsConfig,
  };
}

/**
 * Configuration validation utilities
 */
export const configValidation = {
  /**
   * Validates all required configuration components
   */
  validateAll(): { isValid: boolean; errors: string[] } {
    const errors: string[] = [];

    // Validate environment
    const envValidation = validateRequiredEnv();
    if (!envValidation.isValid) {
      errors.push(...envValidation.errors);
    }

    // Validate critical configurations
    try {
      createRedisConfig();
    } catch (error) {
      errors.push(`Redis config validation failed: ${error}`);
    }

    try {
      createBullMQConfig();
    } catch (error) {
      errors.push(`BullMQ config validation failed: ${error}`);
    }

    try {
      createApiConfig();
    } catch (error) {
      errors.push(`API config validation failed: ${error}`);
    }

    try {
      createDatabaseConfig();
    } catch (error) {
      errors.push(`Database config validation failed: ${error}`);
    }

    // Semantic analysis validation removed - feature disabled as tables don't exist
    // if (featureFlags.semanticAnalysis()) {
    //   try {
    //     if (!getEnv().OPENAI_API_KEY) {
    //       errors.push('OpenAI API key is required when semantic analysis is enabled');
    //     }
    //   } catch (error) {
    //     errors.push(`OpenAI config validation failed: ${error}`);
    //   }
    // }

    return {
      isValid: errors.length === 0,
      errors,
    };
  },

  /**
   * Validates a specific configuration component
   */
  validateComponent(component: keyof AppConfig): { isValid: boolean; error?: string } {
    try {
      switch (component) {
        case 'env':
          validateRequiredEnv();
          break;
        case 'redis':
          createRedisConfig();
          break;
        case 'bullmq':
          createBullMQConfig();
          break;
        case 'api':
          createApiConfig();
          break;
        case 'database':
          createDatabaseConfig();
          break;
        case 'logging':
          createLoggingConfig();
          break;
        // case 'openai': // REMOVED - semantic analysis tables don't exist
        //   // OpenAI config removed - semantic analysis tables don't exist
        //   // if (getEnv().OPENAI_API_KEY) {
        //   //   createOpenAIConfig();
        //   }
        //   break;
        case 'features':
          // featureFlags.semanticAnalysis(); // REMOVED - tables don't exist
          break;
        case 'ingestion':
          ingestionSettings.batchSize();
          break;
        case 'health':
          healthCheckConfig.port();
          break;
        case 'metrics':
          metricsConfig.port();
          break;
        default:
          return { isValid: false, error: `Unknown configuration component: ${component}` };
      }
      return { isValid: true };
    } catch (error) {
      return {
        isValid: false,
        error: error instanceof Error ? error.message : 'Unknown validation error',
      };
    }
  },
};

/**
 * Configuration monitoring utilities
 */
export const configMonitoring = {
  /**
   * Gets configuration summary for monitoring
   */
  getSummary(): Record<string, any> {
    const env = getEnv();

    return {
      environment: env.NODE_ENV,
      port: env.PORT,
      redis: {
        host: env.REDIS_HOST,
        port: env.REDIS_PORT,
        db: env.REDIS_DB,
      },
      api: {
        polymarketBaseUrl: env.POLYMARKET_BASE_URL,
        timeout: env.POLYMARKET_TIMEOUT,
      },
      database: {
        host: env.DB_HOST,
        port: env.DB_PORT,
        database: env.DB_NAME,
      },
      features: {
        // semanticAnalysis: featureFlags.semanticAnalysis(), // REMOVED - tables don't exist
        eventProcessing: featureFlags.eventProcessing(),
        marketProcessing: featureFlags.marketProcessing(),
        metrics: featureFlags.metrics(),
        healthChecks: featureFlags.healthChecks(),
      },
      ingestion: {
        batchSize: ingestionSettings.batchSize(),
        intervalMs: ingestionSettings.intervalMs(),
      },
      bullmq: {
        eventConcurrency: env.BULLMQ_EVENT_CONCURRENCY,
        marketConcurrency: env.BULLMQ_MARKET_CONCURRENCY,
        semanticConcurrency: env.BULLMQ_SEMANTIC_CONCURRENCY,
      },
    };
  },

  /**
   * Checks if configuration is production-ready
   */
  isProductionReady(): { isReady: boolean; warnings: string[] } {
    const warnings: string[] = [];
    const env = getEnv();

    // Check environment
    if (env.NODE_ENV === 'development') {
      warnings.push('Running in development mode');
    }

    // Check critical settings
    if (env.REDIS_HOST === 'localhost' || env.REDIS_HOST === '127.0.0.1') {
      warnings.push('Redis is configured for localhost - ensure this is intentional for production');
    }

    if (env.DB_HOST === 'localhost' || env.DB_HOST === '127.0.0.1') {
      warnings.push('Database is configured for localhost - ensure this is intentional for production');
    }

    if (!env.REDIS_PASSWORD) {
      warnings.push('Redis password is not set - recommended for production');
    }

    // Check feature flags
    if (!featureFlags.healthChecks()) {
      warnings.push('Health checks are disabled - recommended for production');
    }

    if (!featureFlags.metrics()) {
      warnings.push('Metrics collection is disabled - recommended for production monitoring');
    }

    // Check logging
    if (env.LOG_LEVEL === 'debug' || env.LOG_LEVEL === 'trace') {
      warnings.push('Verbose logging is enabled - may impact performance in production');
    }

    if (!env.LOG_FILE_ENABLED) {
      warnings.push('File logging is disabled - recommended for production troubleshooting');
    }

    return {
      isReady: warnings.length === 0,
      warnings,
    };
  },
};

/**
 * Configuration initialization utilities
 */
export const configInitialization = {
  /**
   * Initializes all configuration components
   * Should be called during application startup
   */
  async initialize(): Promise<{ success: boolean; errors: string[] }> {
    const errors: string[] = [];

    try {
      // Validate all configuration
      const validation = configValidation.validateAll();
      if (!validation.isValid) {
        errors.push(...validation.errors);
      }

      // Initialize Redis connection system with pooling
      await initializeRedis();

      // Initialize queue manager
      await queueManager.closeAll(); // Ensure clean state

      return {
        success: errors.length === 0,
        errors,
      };
    } catch (error) {
      errors.push(`Configuration initialization failed: ${error}`);
      return {
        success: false,
        errors,
      };
    }
  },

  /**
   * Sets up graceful shutdown handlers
   */
  setupGracefulShutdown(): void {
    setupRedisGracefulShutdown();
    setupBullMQGracefulShutdown();
  },

  /**
   * Gracefully shuts down all configuration components
   */
  async shutdown(): Promise<void> {
    try {
      // Close queue manager
      await queueManager.closeAll();

      // Shutdown Redis connection system
      await shutdownRedis();

      console.log('All configuration components shut down gracefully');
    } catch (error) {
      console.error('Error during configuration shutdown:', error);
      throw error;
    }
  },
};

/**
 * Configuration hot-reload utilities (for development)
 */
export const configHotReload = {
  /**
   * Reloads environment variables
   * Note: This only works for environment variables that can be safely reloaded
   */
  reloadEnv(): { success: boolean; changes: string[] } {
    // This would need to be implemented based on specific hot-reload requirements
    // For now, return a placeholder implementation
    return {
      success: true,
      changes: [],
    };
  },

  /**
   * Validates if configuration supports hot reload
   */
  canHotReload(component: keyof AppConfig): boolean {
    // Most configurations require application restart
    // Only some components like logging level can be hot-reloaded
    switch (component) {
      case 'logging':
        return true;
      case 'features':
        return true;
      default:
        return false;
    }
  },
};

/**
 * Default configuration export for backward compatibility
 */
export const config = getAppConfig();

/**
 * Configuration constants
 */
export const CONFIG_CONSTANTS = {
  DEFAULT_REDIS_PORT: 6379,
  DEFAULT_DB_PORT: 5432,
  DEFAULT_API_TIMEOUT: 30000,
  DEFAULT_BATCH_SIZE: 100,
  DEFAULT_INGESTION_INTERVAL: 300000, // 5 minutes
  DEFAULT_MAX_RETRIES: 3,
  MIN_CONCURRENCY: 1,
  MAX_CONCURRENCY: 50,
  DEFAULT_JOB_TTL: 24 * 60 * 60 * 1000, // 24 hours
} as const;

/**
 * Configuration validation schemas (for external validation tools)
 */
export const validationSchemas = {
  redis: {
    required: ['host', 'port'],
    optional: ['password', 'db', 'maxRetriesPerRequest'],
    types: {
      host: 'string',
      port: 'number',
      password: 'string',
      db: 'number',
      maxRetriesPerRequest: 'number',
    },
  },
  database: {
    required: ['host', 'port', 'database', 'username', 'password'],
    optional: ['ssl', 'maxConnections'],
    types: {
      host: 'string',
      port: 'number',
      database: 'string',
      username: 'string',
      password: 'string',
      ssl: 'boolean',
      maxConnections: 'number',
    },
  },
  api: {
    required: ['baseUrl', 'timeout'],
    optional: ['retries', 'rateLimit'],
    types: {
      baseUrl: 'string',
      timeout: 'number',
      retries: 'number',
      rateLimit: 'object',
    },
  },
} as const;

// Export the main configuration object as default
export default config;
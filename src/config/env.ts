/**
 * Environment variable validation with Zod
 * Provides type-safe environment configuration with comprehensive validation
 */

import { z } from 'zod';
import { RedisConfig, BullMQConfig, ApiConfig, DatabaseConfig, LoggingConfig } from '../types';

// Define the environment variable schema
const envSchema = z
  .object({
    // Node.js environment
    NODE_ENV: z.enum(['development', 'production', 'test']).default('development'),
    PORT: z.coerce.number().int().positive().default(3000),

    // Redis Configuration
    REDIS_HOST: z.string().min(1).default('localhost'),
    REDIS_PORT: z.coerce.number().int().positive().default(6379),
    REDIS_PASSWORD: z.string().optional(),
    REDIS_DB: z.coerce.number().int().min(0).default(0),
    REDIS_MAX_RETRIES: z.coerce.number().int().min(0).default(3),
    REDIS_RETRY_DELAY: z.coerce.number().int().min(0).default(1000),
    REDIS_KEEP_ALIVE: z.coerce.number().int().positive().default(30000),
    REDIS_FAMILY: z.enum(['4', '6']).transform(Number).default(4),

    // BullMQ Configuration
    BULLMQ_REMOVE_ON_COMPLETE: z.coerce.number().int().min(0).default(100),
    BULLMQ_REMOVE_ON_FAIL: z.coerce.number().int().min(0).default(50),
    BULLMQ_DEFAULT_ATTEMPTS: z.coerce.number().int().min(1).default(3),
    BULLMQ_BACKOFF_TYPE: z.enum(['fixed', 'exponential']).default('exponential'),
    BULLMQ_BACKOFF_DELAY: z.coerce.number().int().min(0).default(2000),

    // Concurrency settings
    BULLMQ_EVENT_CONCURRENCY: z.coerce.number().int().min(1).default(5),
    BULLMQ_MARKET_CONCURRENCY: z.coerce.number().int().min(1).default(10),
    BULLMQ_SEMANTIC_CONCURRENCY: z.coerce.number().int().min(1).default(2),

    // API Configuration
    POLYMARKET_BASE_URL: z.string().url().default('https://gamma-api.polymarket.com'),
    POLYMARKET_WS_URL: z.string().url().default('wss://ws.polymarket.com'),
    POLYMARKET_TIMEOUT: z.coerce.number().int().positive().default(30000),
    POLYMARKET_RETRIES: z.coerce.number().int().min(0).default(3),
    POLYMARKET_RETRY_DELAY: z.coerce.number().int().min(0).default(1000),
    POLYMARKET_RATE_LIMIT_RPS: z.coerce.number().int().min(1).default(10),
    POLYMARKET_RATE_LIMIT_BURST: z.coerce.number().int().min(1).default(20),

    // Database Configuration
    DB_HOST: z.string().min(1).default('localhost'),
    DB_PORT: z.coerce.number().int().positive().default(5432),
    DB_NAME: z.string().min(1).default('prediction_market'),
    DB_USER: z.string().min(1).default('postgres'),
    DB_PASSWORD: z.string().optional(),
    DB_SSL: z.enum(['true', 'false']).transform(Boolean).default(false),
    DB_MAX_CONNECTIONS: z.coerce.number().int().min(1).default(20),
    DB_IDLE_TIMEOUT: z.coerce.number().int().positive().default(30000),
    DB_CONNECTION_TIMEOUT: z.coerce.number().int().positive().default(10000),

    // Supabase Configuration
    SUPABASE_URL: z.string().url().optional(),
    SUPABASE_ANON_KEY: z.string().optional(),
    SUPABASE_SERVICE_ROLE_KEY: z.string().optional(),

    // Logging Configuration
    LOG_LEVEL: z.enum(['trace', 'debug', 'info', 'warn', 'error', 'fatal']).default('info'),
    LOG_PRETTY_PRINT: z.enum(['true', 'false']).transform(Boolean).default(true),
    LOG_TIMESTAMP: z.enum(['true', 'false']).transform(Boolean).default(true),
    LOG_CLI_COLORS: z.enum(['true', 'false']).transform(Boolean).default(true),
    LOG_FILE_ENABLED: z.enum(['true', 'false']).transform(Boolean).default(false),
    LOG_FILE_PATH: z.string().optional(),
    LOG_FILE_MAX_SIZE: z.string().optional(),
    LOG_FILE_MAX_FILES: z.coerce.number().int().min(1).default(5),

    // Feature Flags
    // ENABLE_SEMANTIC_ANALYSIS: z.enum(['true', 'false']).transform(Boolean).default(false), // REMOVED - tables don't exist
    ENABLE_EVENT_PROCESSING: z.enum(['true', 'false']).transform(Boolean).default(true),
    ENABLE_MARKET_PROCESSING: z.enum(['true', 'false']).transform(Boolean).default(true),
    ENABLE_METRICS: z.enum(['true', 'false']).transform(Boolean).default(false),
    ENABLE_HEALTH_CHECKS: z.enum(['true', 'false']).transform(Boolean).default(true),

    // Event Filtering Features
    SKIP_SPORTS_EVENTS: z.enum(['true', 'false']).transform(Boolean).default(true),
    REQUIRE_DB_FIELDS: z.enum(['true', 'false']).transform(Boolean).default(true),
    ENABLE_DB_FIELD_FILTER: z.enum(['true', 'false']).transform(Boolean).default(true),

    // Ingestion Settings
    INGESTION_BATCH_SIZE: z.coerce.number().int().min(1).default(100),
    INGESTION_INTERVAL_MS: z.coerce.number().int().min(1000).default(300000), // 5 minutes
    INGESTION_MAX_RETRIES: z.coerce.number().int().min(0).default(3),
    INGESTION_RETRY_DELAY_MS: z.coerce.number().int().min(0).default(5000),
    INGESTION_API_DELAY_MS: z.coerce.number().int().min(100).default(1200), // 1.2 seconds for rate limiting

    // OpenAI Configuration (for semantic analysis) - REMOVED
    // Semantic analysis tables don't exist in database schema
    // OPENAI_API_KEY: z.string().optional(),
    // OPENAI_MODEL: z.string().default('text-embedding-ada-002'),
    // OPENAI_MAX_RETRIES: z.coerce.number().int().min(0).default(3),
    // OPENAI_TIMEOUT_MS: z.coerce.number().int().positive().default(30000),

    // Health Check Configuration
    HEALTH_CHECK_PORT: z.coerce.number().int().positive().default(3001),
    HEALTH_CHECK_INTERVAL: z.coerce.number().int().positive().default(30000),

    // Metrics Configuration
    METRICS_PORT: z.coerce.number().int().positive().default(9090),
    METRICS_PATH: z.string().default('/metrics'),
  })
  .refine(
    (data) => {
      // If file logging is enabled, require file path
      if (data.LOG_FILE_ENABLED && !data.LOG_FILE_PATH) {
        return false;
      }
      return true;
    },
    {
      message: 'LOG_FILE_PATH is required when LOG_FILE_ENABLED is true',
      path: ['LOG_FILE_PATH'],
    }
  )
  // NOTE: Semantic analysis validation removed - feature disabled as tables don't exist in schema
// .refine(
//   (data) => {
//     // If semantic analysis is enabled, require OpenAI API key
//     if (data.ENABLE_SEMANTIC_ANALYSIS && !data.OPENAI_API_KEY) {
//       return false;
//     }
//     return true;
//   },
//   {
//     message: 'OPENAI_API_KEY is required when ENABLE_SEMANTIC_ANALYSIS is true',
//     path: ['OPENAI_API_KEY'],
//   }
// );

// Type inference for the validated environment
export type ValidatedEnv = z.infer<typeof envSchema>;

/**
 * Validates and parses environment variables
 * @throws {Error} If environment variables are invalid
 */
function validateEnv(): ValidatedEnv {
  try {
    return envSchema.parse(process.env);
  } catch (error) {
    if (error instanceof z.ZodError) {
      const errorMessages = error.issues.map(
        (err) => `${err.path.join('.')}: ${err.message}`
      );
      throw new Error(
        `Environment validation failed:\n${errorMessages.join('\n')}`
      );
    }
    throw new Error(`Environment validation failed: ${error}`);
  }
}

// Cache the validated environment
let _env: ValidatedEnv | null = null;

/**
 * Gets the validated environment variables
 * Validates on first call and caches the result
 */
export function getEnv(): ValidatedEnv {
  if (_env === null) {
    _env = validateEnv();
  }
  return _env;
}

/**
 * Creates Redis configuration from environment variables
 */
export function createRedisConfig(): RedisConfig {
  const env = getEnv();

  return {
    host: env.REDIS_HOST,
    port: env.REDIS_PORT,
    password: env.REDIS_PASSWORD,
    db: env.REDIS_DB,
    maxRetriesPerRequest: env.REDIS_MAX_RETRIES,
    lazyConnect: true,
    keepAlive: env.REDIS_KEEP_ALIVE,
    family: env.REDIS_FAMILY as 4 | 6,
  };
}

/**
 * Creates BullMQ configuration from environment variables
 */
export function createBullMQConfig(): BullMQConfig {
  const env = getEnv();

  return {
    connection: createRedisConfig(),
    defaultJobOptions: {
      removeOnComplete: env.BULLMQ_REMOVE_ON_COMPLETE,
      removeOnFail: env.BULLMQ_REMOVE_ON_FAIL,
      attempts: env.BULLMQ_DEFAULT_ATTEMPTS,
      backoff: {
        type: env.BULLMQ_BACKOFF_TYPE,
        delay: env.BULLMQ_BACKOFF_DELAY,
      },
    },
    concurrency: {
      eventProcessor: env.BULLMQ_EVENT_CONCURRENCY,
      marketProcessor: env.BULLMQ_MARKET_CONCURRENCY,
      // semanticAnalysis: env.BULLMQ_SEMANTIC_CONCURRENCY, // REMOVED - tables don't exist
    },
  };
}

/**
 * Creates API configuration from environment variables
 */
export function createApiConfig(): ApiConfig {
  const env = getEnv();

  return {
    polymarket: {
      baseUrl: env.POLYMARKET_BASE_URL,
      wsUrl: env.POLYMARKET_WS_URL,
      timeout: env.POLYMARKET_TIMEOUT,
      retries: env.POLYMARKET_RETRIES,
      retryDelay: env.POLYMARKET_RETRY_DELAY,
      rateLimit: {
        requestsPerSecond: env.POLYMARKET_RATE_LIMIT_RPS,
        burstSize: env.POLYMARKET_RATE_LIMIT_BURST,
      },
    },
  };
}

/**
 * Creates database configuration from environment variables
 */
export function createDatabaseConfig(): DatabaseConfig {
  const env = getEnv();

  return {
    host: env.DB_HOST,
    port: env.DB_PORT,
    database: env.DB_NAME,
    username: env.DB_USER,
    password: env.DB_PASSWORD,
    ssl: env.DB_SSL,
    maxConnections: env.DB_MAX_CONNECTIONS,
    idleTimeoutMillis: env.DB_IDLE_TIMEOUT,
    connectionTimeoutMillis: env.DB_CONNECTION_TIMEOUT,
  };
}

/**
 * Creates logging configuration from environment variables
 */
export function createLoggingConfig(): LoggingConfig {
  const env = getEnv();

  return {
    level: env.LOG_LEVEL,
    prettyPrint: env.LOG_PRETTY_PRINT,
    timestamp: env.LOG_TIMESTAMP,
    cliColors: env.LOG_CLI_COLORS,
    file: env.LOG_FILE_ENABLED
      ? {
          enabled: true,
          path: env.LOG_FILE_PATH!,
          maxSize: env.LOG_FILE_MAX_SIZE || '10MB',
          maxFiles: env.LOG_FILE_MAX_FILES,
        }
      : undefined,
  };
}

/**
 * Validates that all required environment variables are present
 * Useful for startup validation
 */
export function validateRequiredEnv(): {
  isValid: boolean;
  errors: string[];
} {
  try {
    validateEnv();
    return { isValid: true, errors: [] };
  } catch (error) {
    if (error instanceof Error) {
      return { isValid: false, errors: [error.message] };
    }
    return { isValid: false, errors: ['Unknown validation error'] };
  }
}

/**
 * Feature flags extracted from environment
 */
export const featureFlags = {
  // semanticAnalysis: () => getEnv().ENABLE_SEMANTIC_ANALYSIS, // REMOVED - tables don't exist
  eventProcessing: () => getEnv().ENABLE_EVENT_PROCESSING,
  marketProcessing: () => getEnv().ENABLE_MARKET_PROCESSING,
  metrics: () => getEnv().ENABLE_METRICS,
  healthChecks: () => getEnv().ENABLE_HEALTH_CHECKS,
};

/**
 * Ingestion settings from environment
 */
export const ingestionSettings = {
  batchSize: () => getEnv().INGESTION_BATCH_SIZE,
  intervalMs: () => getEnv().INGESTION_INTERVAL_MS,
  maxRetries: () => getEnv().INGESTION_MAX_RETRIES,
  retryDelayMs: () => getEnv().INGESTION_RETRY_DELAY_MS,
};

/**
 * OpenAI configuration (for semantic analysis) - REMOVED
 * Tables don't exist in database schema
 */
// export function createOpenAIConfig() {
//   const env = getEnv();
//
//   return {
//     apiKey: env.OPENAI_API_KEY!,
//     model: env.OPENAI_MODEL,
//     maxRetries: env.OPENAI_MAX_RETRIES,
//     timeout: env.OPENAI_TIMEOUT_MS,
//   };
// }

/**
 * Health check configuration
 */
export const healthCheckConfig = {
  port: () => getEnv().HEALTH_CHECK_PORT,
  interval: () => getEnv().HEALTH_CHECK_INTERVAL,
};

/**
 * Metrics configuration
 */
export const metricsConfig = {
  port: () => getEnv().METRICS_PORT,
  path: () => getEnv().METRICS_PATH,
};

// Export the environment for direct access (use sparingly)
export const env = getEnv();
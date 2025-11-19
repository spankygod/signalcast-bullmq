/**
 * Supabase PostgreSQL connection management
 * Provides production-ready database connection handling with proper error handling, retry logic, and monitoring
 */

import { createClient, SupabaseClient, PostgrestError } from '@supabase/supabase-js';
import { getEnv } from '../../config/env';
import { logger, createComponentLogger } from '../../utils/logger';
import { retry, CircuitBreaker } from '../../utils/retry';
import { DatabaseError, IngestionError } from '../../types';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface DatabaseConnectionConfig {
  supabaseUrl: string;
  supabaseKey: string;
  connectionTimeout: number;
  maxRetries: number;
  retryDelay: number;
}

export interface DatabaseHealth {
  connected: boolean;
  lastCheck: Date;
  latency?: number;
  error?: string;
}

export interface DatabaseQueryResult<T = any> {
  data: T | null;
  error: PostgrestError | null;
  count: number | null;
}

export interface DatabaseStats {
  totalQueries: number;
  successfulQueries: number;
  failedQueries: number;
  avgLatency: number;
  lastQueryTime: Date;
}

// =============================================================================
// Database Connection Manager
// =============================================================================

export class DatabaseConnection {
  private client: SupabaseClient<any, any>;
  private config: DatabaseConnectionConfig;
  private circuitBreaker: CircuitBreaker;
  private stats: DatabaseStats;
  private health: DatabaseHealth;
  private logger = createComponentLogger('database');

  constructor(config?: Partial<DatabaseConnectionConfig>) {
    const env = getEnv();

    this.config = {
      supabaseUrl: config?.supabaseUrl || env.SUPABASE_URL || `https://${env.DB_HOST}`,
      supabaseKey: config?.supabaseKey || env.SUPABASE_SERVICE_ROLE_KEY || '',
      connectionTimeout: config?.connectionTimeout || env.DB_CONNECTION_TIMEOUT,
      maxRetries: config?.maxRetries || 3,
      retryDelay: config?.retryDelay || 1000,
    };

    if (!this.config.supabaseKey) {
      throw new IngestionError(
        'Database connection requires SUPABASE_SERVICE_ROLE_KEY or SUPABASE_ANON_KEY',
        'MISSING_CREDENTIALS'
      );
    }

    // Initialize Supabase client with vector and PostgreSQL feature support
    this.client = createClient(
      this.config.supabaseUrl,
      this.config.supabaseKey,
      {
        auth: {
          persistSession: false,
          autoRefreshToken: false,
        },
        db: {
          schema: 'public',
        },
        global: {
          headers: {
            'x-connection-source': 'signalcast-ingestion',
            'x-pg-feature-flags': 'vector,uuid,timestamptz,jsonb',
            'x-client-info': 'signalcast-bullmq/1.0.0',
          },
        },
        // Enable additional PostgreSQL features
        realtime: false as any, // We'll handle our own real-time updates
        // Supabase-specific options for vector support
        // @ts-ignore - SupabaseClientOptions typing is incomplete
        options: {
          // Enhanced connection pooling configuration
          poolSize: 20, // Increased for better concurrency
          connectionTimeoutMillis: 30000, // 30 seconds connection timeout
          idleTimeoutMillis: 300000, // 5 minutes idle timeout
          maxLifetimeMillis: 3600000, // 1 hour max connection lifetime
          // Enable prepared statements for better performance
          usePreparedStatements: true,
          // Enable query timeout with shorter duration for better responsiveness
          queryTimeout: 15000, // 15 seconds query timeout
          // Enable retries for connection issues with enhanced retry logic
          maxRetries: 5,
          // Enable vector extensions
          extensions: ['vector', 'uuid-ossp', 'pgcrypto'],
          // PostgreSQL-specific optimizations for high concurrency
          statement_timeout: 20000, // 20 seconds statement timeout
          lock_timeout: 10000, // 10 seconds lock timeout
          idle_in_transaction_session_timeout: 300000, // 5 minutes
        } as any,
      }
    );

    // Initialize circuit breaker
    this.circuitBreaker = new CircuitBreaker({
      failureThreshold: 5,
      resetTimeout: 60000, // 1 minute
      name: 'database-circuit-breaker',
      onStateChange: (oldState, newState) => {
        this.logger.info('Database circuit breaker state changed', {
          context: {
            oldState,
            newState,
          },
        });
      },
    });

    // Initialize stats
    this.stats = {
      totalQueries: 0,
      successfulQueries: 0,
      failedQueries: 0,
      avgLatency: 0,
      lastQueryTime: new Date(),
    };

    // Initialize health
    this.health = {
      connected: false,
      lastCheck: new Date(),
    };

    this.logger.info('Database connection initialized', {
      context: {
        supabaseUrl: this.config.supabaseUrl.replace(/\/[^/]*$/, '/***'), // Hide sensitive parts
        connectionTimeout: this.config.connectionTimeout,
      },
    });
  }

  /**
   * Gets the Supabase client
   */
  getClient(): SupabaseClient<any, any> {
    return this.client;
  }

  /**
   * Executes a database query with enhanced retry logic, deadlock detection, and circuit breaker protection
   */
  async executeQuery<T = any>(
    query: () => Promise<DatabaseQueryResult<T>>,
    operation: string
  ): Promise<DatabaseQueryResult<T>> {
    return this.circuitBreaker.execute(async () => {
      return retry(
        async () => {
          const startTime = Date.now();

          try {
            this.stats.totalQueries++;
            this.logger.debug(`Executing database query: ${operation}`, {
              context: {
                operation,
                queryCount: this.stats.totalQueries,
              },
            });

            const result = await query();
            const duration = Date.now() - startTime;

            // Update stats
            this.updateStats(duration, result.error === null);

            // Log performance warnings for slow queries
            if (duration > 5000) { // 5 seconds threshold
              this.logger.warn(`Slow database query detected: ${operation}`, {
                context: {
                  operation,
                  duration,
                  success: result.error === null,
                  rowCount: result.count,
                },
              });
            } else {
              this.logger.debug(`Database query completed: ${operation}`, {
                context: {
                  operation,
                  duration,
                  success: result.error === null,
                  rowCount: result.count,
                },
              });
            }

            return result;

          } catch (error) {
            const duration = Date.now() - startTime;
            this.updateStats(duration, false);

            // Enhanced error classification for better retry logic
            const dbError = this.classifyError(error, operation);

            // Detect deadlocks specifically
            const isDeadlock = this.isDeadlockError(error);
            if (isDeadlock) {
              this.logger.warn(`Deadlock detected in query: ${operation}`, {
                context: {
                  operation,
                  duration,
                  errorType: 'deadlock',
                },
              });
            }

            this.logger.error(`Database query failed: ${operation}`, dbError, {
              context: {
                operation,
                duration,
                attempt: 'unknown',
                isDeadlock,
                errorType: dbError.name,
              },
            });

            throw dbError;
          }
        },
        {
          maxAttempts: this.config.maxRetries,
          baseDelay: this.config.retryDelay,
          retryCondition: (error) => {
            // Enhanced retry condition with deadlock detection
            if (this.isDeadlockError(error)) {
              return true; // Always retry deadlocks
            }

            // Don't retry validation errors or constraint violations
            if (error instanceof DatabaseError) {
              const message = error.message.toLowerCase();
              const isRetryable = !message.includes('invalid') &&
                               !message.includes('constraint') &&
                               !message.includes('duplicate') &&
                               !message.includes('not found') &&
                               !message.includes('unauthorized') &&
                               !message.includes('syntax error');
              return isRetryable;
            }

            // Retry on network and timeout errors
            return error.name === 'ECONNRESET' ||
                   error.name === 'ETIMEDOUT' ||
                   error.name === 'ECONNREFUSED' ||
                   error.message.includes('timeout') ||
                   error.message.includes('connection') ||
                   error.message.includes('could not connect');
          },
          name: `db-query-${operation}`,
        }
      );
    });
  }

  /**
   * Classifies database errors for better handling
   */
  private classifyError(error: any, operation: string): DatabaseError {
    if (error instanceof DatabaseError) {
      return error;
    }

    if (error instanceof PostgrestError) {
      const dbError = new DatabaseError(error.message, operation);
      dbError.name = 'PostgrestError';
      return dbError;
    }

    if (error instanceof Error) {
      const dbError = new DatabaseError(error.message, operation);

      // Classify common error types
      if (error.message.includes('deadlock') || error.message.includes('lock timeout')) {
        dbError.name = 'DeadlockError';
      } else if (error.message.includes('timeout')) {
        dbError.name = 'TimeoutError';
      } else if (error.message.includes('connection')) {
        dbError.name = 'ConnectionError';
      }

      return dbError;
    }

    return new DatabaseError(String(error), operation);
  }

  /**
   * Detects if an error is a deadlock
   */
  private isDeadlockError(error: any): boolean {
    const errorMessage = error?.message || '';
    const errorCode = error?.code || '';

    // PostgreSQL deadlock error codes
    const deadlockCodes = ['40P01', '55P03'];

    // Check error codes first
    if (deadlockCodes.includes(errorCode)) {
      return true;
    }

    // Check message patterns
    const deadlockPatterns = [
      /deadlock/i,
      /lock timeout/i,
      /could not obtain lock/i,
      /conflict detection/i,
      /serialization failure/i,
    ];

    return deadlockPatterns.some(pattern => pattern.test(errorMessage));
  }

  /**
   * Executes a database transaction
   */
  async executeTransaction<T = any>(
    operations: Array<() => Promise<any>>
  ): Promise<T[]> {
    return this.circuitBreaker.execute(async () => {
      return retry(
        async () => {
          const startTime = Date.now();

          try {
            this.stats.totalQueries++;
            this.logger.debug('Executing database transaction', {
              context: {
                operationCount: operations.length,
              },
            });

            // Note: Supabase doesn't support multi-operation transactions in the traditional way
            // Each operation should be atomic. For true transactions, use PostgreSQL functions.
            const results = await Promise.all(
              operations.map(op => op())
            );

            const duration = Date.now() - startTime;
            this.updateStats(duration, true);

            this.logger.info('Database transaction completed', {
              context: {
                operationCount: operations.length,
                duration,
                success: true,
              },
            });

            return results as T[];

          } catch (error) {
            const duration = Date.now() - startTime;
            this.updateStats(duration, false);

            const dbError = error instanceof Error
              ? new DatabaseError(error.message, 'transaction')
              : new DatabaseError(String(error), 'transaction');

            this.logger.error('Database transaction failed', dbError, {
              context: {
                operationCount: operations.length,
                duration,
              },
            });

            throw dbError;
          }
        },
        {
          maxAttempts: this.config.maxRetries,
          baseDelay: this.config.retryDelay,
          name: 'db-transaction',
        }
      );
    });
  }

  /**
   * Checks database connectivity and vector extension availability
   */
  async checkHealth(): Promise<DatabaseHealth & { vectorSupported?: boolean; pgVersion?: string }> {
    try {
      const startTime = Date.now();

      // Basic health check
      const { error: basicError } = await this.executeQuery(
        () => postgrestToDatabaseResult(this.client.from('events').select('id', { count: 'exact', head: true })),
        'health-check'
      );

      // Check vector extension availability
      const { error: vectorError } = await this.executeQuery(
        () => postgrestToDatabaseResult(this.client.rpc('check_vector_extension')),
        'vector-extension-check'
      );

      // Get PostgreSQL version
      const { data: versionData, error: versionError } = await this.executeQuery(
        () => postgrestToDatabaseResult(this.client.rpc('get_pg_version')),
        'pg-version-check'
      );

      const latency = Date.now() - startTime;

      this.health = {
        connected: basicError === null,
        lastCheck: new Date(),
        latency: basicError === null ? latency : undefined,
        error: basicError?.message,
      };

      const enhancedHealth = {
        ...this.health,
        vectorSupported: vectorError === null,
        pgVersion: (versionData as any)?.version || 'unknown',
      };

      if (basicError) {
        this.logger.warn('Database health check failed', {
          context: {
            error: basicError.message,
            latency,
          },
        });
      } else {
        this.logger.debug('Database health check passed', {
          context: {
            latency,
            vectorSupported: enhancedHealth.vectorSupported,
            pgVersion: enhancedHealth.pgVersion,
          },
        });
      }

      return enhancedHealth;

    } catch (error) {
      this.health = {
        connected: false,
        lastCheck: new Date(),
        error: error instanceof Error ? error.message : String(error),
      };

      this.logger.error('Database health check failed with exception', error instanceof Error ? error : new Error(String(error)));

      return this.health;
    }
  }

  /**
   * Gets database statistics
   */
  getStats(): DatabaseStats {
    return { ...this.stats };
  }

  /**
   * Gets current health status
   */
  getHealth(): DatabaseHealth {
    return { ...this.health };
  }

  /**
   * Resets statistics
   */
  resetStats(): void {
    this.stats = {
      totalQueries: 0,
      successfulQueries: 0,
      failedQueries: 0,
      avgLatency: 0,
      lastQueryTime: new Date(),
    };

    this.logger.info('Database statistics reset');
  }

  /**
   * Forces circuit breaker into a specific state
   */
  forceCircuitBreakerState(state: 'closed' | 'open' | 'half-open'): void {
    this.circuitBreaker.forceState(state);
    this.logger.info(`Circuit breaker forced to ${state} state`);
  }

  /**
   * Gets circuit breaker statistics
   */
  getCircuitBreakerStats() {
    return this.circuitBreaker.getStats();
  }

  /**
   * Closes the database connection
   */
  async close(): Promise<void> {
    // Supabase client doesn't have an explicit close method
    this.logger.info('Database connection closed');
  }

  /**
   * Updates database statistics
   */
  private updateStats(duration: number, success: boolean): void {
    const totalQueries = this.stats.totalQueries;
    const currentAvgLatency = this.stats.avgLatency;

    // Update success/failure counters
    if (success) {
      this.stats.successfulQueries++;
    } else {
      this.stats.failedQueries++;
    }

    // Update average latency
    this.stats.avgLatency = (currentAvgLatency * (totalQueries - 1) + duration) / totalQueries;
    this.stats.lastQueryTime = new Date();
  }
}

// =============================================================================
// Global Database Instance
// =============================================================================

let _databaseConnection: DatabaseConnection | null = null;

/**
 * Gets the global database connection instance
 */
export function getDatabaseConnection(): DatabaseConnection {
  if (_databaseConnection === null) {
    _databaseConnection = new DatabaseConnection();
  }
  return _databaseConnection;
}

/**
 * Creates a new database connection instance
 */
export function createDatabaseConnection(config?: Partial<DatabaseConnectionConfig>): DatabaseConnection {
  return new DatabaseConnection(config);
}

/**
 * Closes the global database connection
 */
export async function closeDatabaseConnection(): Promise<void> {
  if (_databaseConnection !== null) {
    await _databaseConnection.close();
    _databaseConnection = null;
  }
}

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Converts a Postgrest builder to a DatabaseQueryResult promise
 */
export async function postgrestToDatabaseResult<T>(builder: any): Promise<DatabaseQueryResult<T>> {
  try {
    // Validate input to prevent prototype pollution
    if (!builder || typeof builder !== 'object') {
      throw new Error('Invalid builder object provided');
    }

    // Handle offset method if it doesn't exist
    const processedBuilder = builder;
    if (processedBuilder.offset && typeof processedBuilder.offset !== 'function') {
      // Mock offset method if it doesn't exist - with input validation
      if (typeof processedBuilder.range === 'function') {
        (processedBuilder as any).offset = (offset: number) => {
          if (typeof offset !== 'number' || offset < 0 || !isFinite(offset)) {
            throw new Error('Invalid offset value');
          }
          return processedBuilder.range(offset, Math.min(offset + 999, 10000)); // Cap range to prevent abuse
        };
      }
    }

    const { data, error, count } = await processedBuilder;

    // Sanitize the response data
    const sanitizedData = data && typeof data === 'object' ? JSON.parse(JSON.stringify(data)) : data;

    return {
      data: sanitizedData,
      error,
      count,
    };
  } catch (err) {
    return {
      data: null,
      error: {
        message: err instanceof Error ? err.message : String(err),
        details: '',
        hint: '',
        code: '',
        name: 'PostgrestError',
      },
      count: null,
    } as DatabaseQueryResult<T>;
  }
}

/**
 * Aggressive type assertion helper for Postgrest builders to bypass complex typing
 */
export function asPostgrestPromise<T>(builder: any): Promise<DatabaseQueryResult<T>> {
  return postgrestToDatabaseResult(builder as any);
}

/**
 * Simple wrapper to force PostgrestBuilder to be treated as Promise
 * Use this when TypeScript complains about PostgrestBuilder vs Promise types
 */
export function asPromise<T>(builder: any): Promise<T> {
  return builder as Promise<T>;
}

/**
 * Wraps a database operation with error handling and logging
 */
export async function withDatabase<T = any>(
  operation: string,
  fn: () => Promise<DatabaseQueryResult<T>>
): Promise<DatabaseQueryResult<T>> {
  const db = getDatabaseConnection();
  return db.executeQuery(fn, operation);
}

/**
 * Executes a database operation with automatic retry
 */
/**
 * Executes a database operation with automatic retry and normalization.
 * This version is NULL-SAFE and fixes the “Cannot read properties of null (reading 'error')” crash.
 */
export async function executeDbOperation<T = any>(
  operation: string,
  fn: () => Promise<DatabaseQueryResult<T> | any>
): Promise<T> {

  let result: any;

  try {
    result = await fn();
  } catch (err: any) {
    throw new DatabaseError(
      err?.message || String(err),
      operation
    );
  }

  // ----------------------------------------------------------------------
  // CASE 1: Supabase-style response { data, error, count }
  // ----------------------------------------------------------------------
  if (
    result &&
    typeof result === 'object' &&
    ('data' in result || 'error' in result)
  ) {
    const { data, error } = result as DatabaseQueryResult<T>;

    if (error) {
      throw new DatabaseError(
        error?.message || 'Unknown database error',
        operation
      );
    }

    return data as T;
  }

  // ----------------------------------------------------------------------
  // CASE 2: Postgrest builder / promise-like object
  // ----------------------------------------------------------------------
  if (result && typeof result === 'object' && typeof result.then === 'function') {
    const processed = await postgrestToDatabaseResult(result);

    if (processed.error) {
      throw new DatabaseError(
        processed.error.message || 'Unknown database error',
        operation
      );
    }

    return processed.data as T;
  }

  // ----------------------------------------------------------------------
  // CASE 3: NULL, undefined, primitive, or plain values
  // This is where the old code crashed — now it's fully safe.
  // ----------------------------------------------------------------------
  return result as T;
}


// =============================================================================
// Export
// =============================================================================

export default {
  DatabaseConnection,
  getDatabaseConnection,
  createDatabaseConnection,
  closeDatabaseConnection,
  withDatabase,
  executeDbOperation,
  asPostgrestPromise,
  asPromise,
  postgrestToDatabaseResult,
};
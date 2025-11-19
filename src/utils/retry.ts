/**
 * Exponential backoff retry mechanism with circuit breaker
 * Provides robust retry logic for external API calls, database operations, and other transient failures
 */

import { sleep, exponentialBackoff, calculateRetryDelay, JitterStrategy } from './sleep';
import { logger } from './logger';
import { IngestionError } from '../types';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface RetryOptions {
  maxAttempts?: number;
  baseDelay?: number;
  maxDelay?: number;
  backoffMultiplier?: number;
  jitter?: boolean;
  jitterStrategy?: JitterStrategy;
  retryCondition?: (error: Error) => boolean;
  onRetry?: (error: Error, attempt: number, delay: number) => void | Promise<void>;
  signal?: AbortSignal;
  timeout?: number;
  name?: string;
}

export interface CircuitBreakerOptions {
  failureThreshold?: number;
  resetTimeout?: number;
  monitoringPeriod?: number;
  halfOpenMaxCalls?: number;
  name?: string;
  onStateChange?: (oldState: CircuitBreakerState, newState: CircuitBreakerState) => void;
}

export type CircuitBreakerState = 'closed' | 'open' | 'half-open';

export interface CircuitBreakerStats {
  state: CircuitBreakerState;
  failures: number;
  successes: number;
  lastFailureTime?: number;
  lastSuccessTime?: number;
  halfOpenCalls: number;
}

export interface RetryStats {
  attempts: number;
  totalDuration: number;
  errors: Error[];
  finalError?: Error;
}

export interface RetryResult<T> {
  success: boolean;
  result?: T;
  error?: Error;
  stats: RetryStats;
}

// =============================================================================
// Error Classification
// =============================================================================

export class RetryableError extends IngestionError {
  constructor(message: string, details?: any) {
    super(message, 'RETRYABLE_ERROR', details);
    this.name = 'RetryableError';
  }
}

export class NonRetryableError extends IngestionError {
  constructor(message: string, details?: any) {
    super(message, 'NON_RETRYABLE_ERROR', details);
    this.name = 'NonRetryableError';
  }
}

export class CircuitBreakerOpenError extends IngestionError {
  constructor(circuitBreakerName: string, resetTime?: number) {
    const message = `Circuit breaker '${circuitBreakerName}' is open`;
    const details = { circuitBreakerName, resetTime };
    super(message, 'CIRCUIT_BREAKER_OPEN', details);
    this.name = 'CircuitBreakerOpenError';
  }
}

export class MaxRetriesExceededError extends IngestionError {
  constructor(message: string, attempts: number, errors: Error[]) {
    super(message, 'MAX_RETRIES_EXCEEDED', { attempts, errorCount: errors.length });
    this.name = 'MaxRetriesExceededError';
  }
}

// =============================================================================
// Retry Condition Functions
// =============================================================================

/**
 * Default retry condition - retry on network errors and 5xx status codes
 */
export function defaultRetryCondition(error: Error): boolean {
  // Don't retry non-retryable errors
  if (error instanceof NonRetryableError) {
    return false;
  }

  // Always retry retryable errors
  if (error instanceof RetryableError) {
    return true;
  }

  // Network-related errors
  if (error.name === 'ECONNRESET' ||
      error.name === 'ECONNREFUSED' ||
      error.name === 'ETIMEDOUT' ||
      error.name === 'ENOTFOUND' ||
      error.message.includes('timeout') ||
      error.message.includes('network') ||
      error.message.includes('connection')) {
    return true;
  }

  // HTTP status code errors (if available)
  const statusCode = (error as any).statusCode || (error as any).status;
  if (statusCode) {
    // Retry on server errors (5xx) and some client errors (429, 408)
    return statusCode >= 500 || statusCode === 429 || statusCode === 408;
  }

  // Default to retrying unknown errors
  return true;
}

/**
 * Retry condition that only retries on specific error types
 */
export function createErrorTypeRetryCondition(retryableErrorTypes: string[]): (error: Error) => boolean {
  return (error: Error) => {
    return retryableErrorTypes.includes(error.name) || retryableErrorTypes.includes(error.constructor.name);
  };
}

/**
 * Retry condition that only retries on specific status codes
 */
export function createStatusCodeRetryCondition(retryableStatusCodes: number[]): (error: Error) => boolean {
  return (error: Error) => {
    const statusCode = (error as any).statusCode || (error as any).status;
    return statusCode ? retryableStatusCodes.includes(statusCode) : false;
  };
}

/**
 * Combined retry condition - retries if ANY condition passes
 */
export function combineRetryConditions(conditions: ((error: Error) => boolean)[]): (error: Error) => boolean {
  return (error: Error) => {
    return conditions.some(condition => condition(error));
  };
}

// =============================================================================
// Circuit Breaker Implementation
// =============================================================================

export class CircuitBreaker {
  private state: CircuitBreakerState = 'closed';
  private failures = 0;
  private successes = 0;
  private lastFailureTime?: number;
  private lastSuccessTime?: number;
  private nextRetryTime?: number;
  private halfOpenCalls = 0;
  private readonly options: Required<CircuitBreakerOptions>;
  private readonly name: string;

  constructor(options: CircuitBreakerOptions = {}) {
    this.name = options.name || 'unnamed-circuit-breaker';
    this.options = {
      name: this.name,
      failureThreshold: options.failureThreshold || 5,
      resetTimeout: options.resetTimeout || 60000, // 1 minute
      monitoringPeriod: options.monitoringPeriod || 10000, // 10 seconds
      halfOpenMaxCalls: options.halfOpenMaxCalls || 3,
      onStateChange: options.onStateChange || (() => {}),
    };

    logger.debug(`Circuit breaker created: ${this.name}`, {
      name: this.name,
      options: this.options,
    });
  }

  /**
   * Executes a function with circuit breaker protection
   */
  async execute<T>(fn: () => Promise<T>): Promise<T> {
    if (this.state === 'open') {
      if (this.shouldAttemptReset()) {
        this.setState('half-open');
      } else {
        const resetTime = this.lastFailureTime! + this.options.resetTimeout;
        throw new CircuitBreakerOpenError(this.name, resetTime);
      }
    }

    if (this.state === 'half-open') {
      if (this.halfOpenCalls >= this.options.halfOpenMaxCalls) {
        throw new CircuitBreakerOpenError(this.name);
      }
      this.halfOpenCalls++;
    }

    try {
      const result = await fn();
      this.onSuccess();
      return result;
    } catch (error) {
      this.onFailure();
      throw error;
    }
  }

  /**
   * Forces the circuit breaker into a specific state
   */
  forceState(state: CircuitBreakerState): void {
    this.setState(state);
  }

  /**
   * Gets current circuit breaker statistics
   */
  getStats(): CircuitBreakerStats {
    return {
      state: this.state,
      failures: this.failures,
      successes: this.successes,
      lastFailureTime: this.lastFailureTime,
      lastSuccessTime: this.lastSuccessTime,
      halfOpenCalls: this.halfOpenCalls,
    };
  }

  /**
   * Resets the circuit breaker to closed state
   */
  reset(): void {
    logger.debug(`Circuit breaker reset: ${this.name}`);
    this.setState('closed');
    this.failures = 0;
    this.successes = 0;
    this.lastFailureTime = undefined;
    this.lastSuccessTime = undefined;
    this.halfOpenCalls = 0;
  }

  private onSuccess(): void {
    this.successes++;
    this.lastSuccessTime = Date.now();

    if (this.state === 'half-open') {
      logger.info(`Circuit breaker transitioning to closed: ${this.name}`, {
        previousState: 'half-open',
        successes: this.successes,
        failures: this.failures,
      });
      this.setState('closed');
    }

    // Reset failure count on success in closed state
    if (this.state === 'closed') {
      this.failures = 0;
    }
  }

  private onFailure(): void {
    this.failures++;
    this.lastFailureTime = Date.now();

    if (this.state === 'closed' && this.failures >= this.options.failureThreshold) {
      logger.warn(`Circuit breaker transitioning to open: ${this.name}`, {
        previousState: 'closed',
        failures: this.failures,
        threshold: this.options.failureThreshold,
      });
      this.setState('open');
    } else if (this.state === 'half-open') {
      logger.warn(`Circuit breaker transitioning back to open: ${this.name}`, {
        previousState: 'half-open',
        failures: this.failures,
      });
      this.setState('open');
    }
  }

  private shouldAttemptReset(): boolean {
    return Date.now() - (this.lastFailureTime || 0) >= this.options.resetTimeout;
  }

  private setState(newState: CircuitBreakerState): void {
    if (newState === this.state) {
      return;
    }

    const oldState = this.state;
    this.state = newState;

    // Reset half-open calls when leaving half-open state
    if (oldState === 'half-open') {
      this.halfOpenCalls = 0;
    }

    // Cleanup on state change to prevent memory leaks
    if (newState === 'closed') {
      this.failures = 0;
      this.lastFailureTime = undefined;
      this.nextRetryTime = undefined;
    }

    try {
      this.options.onStateChange(oldState, newState);
    } catch (callbackError) {
      logger.error(`Circuit breaker callback error: ${this.name}`, callbackError instanceof Error ? callbackError : new Error(String(callbackError)));
    }

    logger.debug(`Circuit breaker state changed: ${this.name}`, {
      oldState,
      newState,
      failures: this.failures,
      successes: this.successes,
    });
  }
}

// =============================================================================
// Main Retry Function
// =============================================================================

/**
 * Retry a function with exponential backoff
 * @param fn - Function to retry
 * @param options - Retry configuration
 * @returns Promise that resolves with the function result
 */
export async function retry<T>(
  fn: (attempt: number) => Promise<T>,
  options: RetryOptions = {}
): Promise<T> {
  const {
    maxAttempts = 3,
    baseDelay = 1000,
    maxDelay = 30000,
    backoffMultiplier = 2,
    jitter = true,
    jitterStrategy = 'full',
    retryCondition = defaultRetryCondition,
    onRetry,
    signal,
    timeout,
    name = 'unnamed-retry',
  } = options;

  const stats: RetryStats = {
    attempts: 0,
    totalDuration: 0,
    errors: [],
  };

  const startTime = Date.now();

  logger.debug(`Starting retry operation: ${name}`, {
    name,
    maxAttempts,
    baseDelay,
    maxDelay,
    backoffMultiplier,
    jitter,
    jitterStrategy,
  });

  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    // Check for abort signal
    if (signal?.aborted) {
      const error = new Error(`Retry aborted: ${signal.reason}`);
      stats.finalError = error;
      stats.errors.push(error);
      throw error;
    }

    stats.attempts++;

    try {
      // Execute the function with timeout if specified
      const promise = fn(attempt);
      const result = timeout ? await withTimeout(promise, timeout) : await promise;

      // Log success
      const duration = Date.now() - startTime;
      logger.info(`Retry operation succeeded: ${name}`, {
        name,
        attempt,
        totalDuration: duration,
        totalAttempts: stats.attempts,
      });

      return result;

    } catch (error) {
      const err = error instanceof Error ? error : new Error(String(error));
      stats.errors.push(err);

      // Check if we should retry this error
      const shouldRetry = retryCondition(err);

      if (!shouldRetry || attempt === maxAttempts - 1) {
        stats.finalError = err;
        const duration = Date.now() - startTime;
        stats.totalDuration = duration;

        if (!shouldRetry) {
          logger.warn(`Retry operation failed with non-retryable error: ${name}`, {
            name,
            attempt,
            totalAttempts: stats.attempts,
            totalDuration: duration,
            error: err instanceof Error ? err : new Error(String(err)),
            errorType: err.constructor.name,
          });
        } else {
          logger.error(`Retry operation failed after max attempts: ${name}`, {
            name,
            maxAttempts,
            totalAttempts: stats.attempts,
            totalDuration: duration,
            finalError: err.message,
            finalErrorType: err.constructor.name,
          });
        }

        // Throw a more specific error if we've exceeded max retries
        if (attempt === maxAttempts - 1) {
          throw new MaxRetriesExceededError(
            `Max retries (${maxAttempts}) exceeded for ${name}`,
            maxAttempts,
            stats.errors
          );
        }

        throw err;
      }

      // Calculate delay for next attempt
      const delay = await calculateRetryDelay({
        attempt,
        baseDelay,
        maxDelay,
        jitter,
        jitterStrategy,
        backoffMultiplier,
      });

      // Call onRetry callback if provided
      if (onRetry) {
        try {
          await onRetry(err, attempt, delay);
        } catch (callbackError) {
          logger.error(`Error in retry callback: ${name}`, callbackError instanceof Error ? callbackError : new Error(String(callbackError)));
        }
      }

      // Log retry attempt
      logger.warn(`Retry operation failed, retrying: ${name}`, {
        name,
        attempt,
        totalAttempts: stats.attempts,
        nextDelay: delay,
        error: err instanceof Error ? err : new Error(String(err)),
        errorType: err.constructor.name,
      });

      // Sleep before next attempt
      await sleep(delay, {
        signal,
        reason: `retry-${name}-attempt-${attempt}`,
      });
    }
  }

  // This should never be reached
  const finalError = stats.finalError || new Error('Unknown retry error');
  throw new MaxRetriesExceededError(
    `Unexpected retry completion for ${name}`,
    maxAttempts,
    stats.errors
  );
}

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Adds timeout to a promise
 */
async function withTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T> {
  const timeoutPromise = new Promise<never>((_, reject) => {
    setTimeout(() => {
      reject(new Error(`Operation timed out after ${timeoutMs}ms`));
    }, timeoutMs);
  });

  return Promise.race([promise, timeoutPromise]);
}

/**
 * Creates a retry wrapper function
 */
export function createRetryWrapper<T>(
  fn: () => Promise<T>,
  options: RetryOptions = {}
): () => Promise<T> {
  return () => retry(async () => fn(), options);
}

/**
 * Executes multiple functions concurrently with retry
 */
export async function retryParallel<T>(
  functions: Array<() => Promise<T>>,
  options: RetryOptions = {}
): Promise<T[]> {
  const promises = functions.map((fn, index) =>
    retry(async (attempt) => fn(), {
      ...options,
      name: options.name ? `${options.name}-${index}` : `parallel-retry-${index}`,
    })
  );

  return Promise.all(promises);
}

/**
 * Executes functions sequentially with retry
 */
export async function retrySequential<T>(
  functions: Array<() => Promise<T>>,
  options: RetryOptions = {}
): Promise<T[]> {
  const results: T[] = [];

  for (let i = 0; i < functions.length; i++) {
    const result = await retry(async (attempt) => functions[i](), {
      ...options,
      name: options.name ? `${options.name}-${i}` : `sequential-retry-${i}`,
    });
    results.push(result);
  }

  return results;
}

/**
 * Retry with circuit breaker protection
 */
export function retryWithCircuitBreaker<T>(
  fn: () => Promise<T>,
  retryOptions: RetryOptions = {},
  circuitBreakerOptions: CircuitBreakerOptions = {}
): () => Promise<T> {
  const circuitBreaker = new CircuitBreaker(circuitBreakerOptions);

  return () => {
    return circuitBreaker.execute(async () => {
      return retry(async (attempt) => fn(), retryOptions);
    });
  };
}

/**
 * Create a reusable circuit breaker
 */
export function createCircuitBreaker(options: CircuitBreakerOptions = {}): CircuitBreaker {
  return new CircuitBreaker(options);
}

/**
 * Bulk retry - attempts to retry multiple items, continuing on individual failures
 */
export async function retryBulk<T, R>(
  items: T[],
  processor: (item: T, index: number) => Promise<R>,
  options: RetryOptions & { concurrency?: number } = {}
): Promise<Array<{ success: boolean; result?: R; error?: Error }>> {
  const { concurrency = 5, ...retryOptions } = options;

  const results: Array<{ success: boolean; result?: R; error?: Error }> = new Array(items.length);

  const processItem = async (item: T, index: number): Promise<void> => {
    try {
      const result = await retry(async (attempt) => processor(item, index), {
        ...retryOptions,
        name: retryOptions.name ? `${retryOptions.name}-${index}` : `bulk-retry-${index}`,
      });
      results[index] = { success: true, result };
    } catch (error) {
      results[index] = {
        success: false,
        error: error instanceof Error ? error : new Error(String(error))
      };
    }
  };

  // Process items with concurrency limit
  const chunks: T[][] = [];
  for (let i = 0; i < items.length; i += concurrency) {
    chunks.push(items.slice(i, i + concurrency));
  }

  let globalIndex = 0;
  for (const chunk of chunks) {
    await Promise.all(chunk.map((item) => {
      return processItem(item, globalIndex++);
    }));
  }

  return results;
}

// =============================================================================
// Export All Functions and Classes
// =============================================================================

export default {
  retry,
  createRetryWrapper,
  retryParallel,
  retrySequential,
  retryWithCircuitBreaker,
  createCircuitBreaker,
  retryBulk,
  CircuitBreaker,
  RetryableError,
  NonRetryableError,
  CircuitBreakerOpenError,
  MaxRetriesExceededError,
  defaultRetryCondition,
  createErrorTypeRetryCondition,
  createStatusCodeRetryCondition,
  combineRetryConditions,
};
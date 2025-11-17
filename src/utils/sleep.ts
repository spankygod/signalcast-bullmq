/**
 * Async sleep utility with jitter support
 * Provides reliable delay mechanisms for rate limiting, retry logic, and backoff strategies
 */

import { logger } from './logger';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface SleepOptions {
  jitter?: boolean;
  jitterPercentage?: number;
  signal?: AbortSignal;
  reason?: string;
}

export interface BackoffOptions {
  baseDelay: number;
  maxDelay?: number;
  jitter?: boolean;
  jitterPercentage?: number;
  signal?: AbortSignal;
  multiplier?: number;
}

export type JitterStrategy = 'full' | 'equal' | 'decorrelated' | 'exponential';

export interface AdvancedJitterOptions {
  strategy: JitterStrategy;
  baseMs: number;
  capMs?: number;
  sigma?: number; // For decorrelated jitter
}

// =============================================================================
// Basic Sleep Function
// =============================================================================

/**
 * Basic async sleep function
 * @param ms - Number of milliseconds to sleep
 * @param options - Optional configuration for jitter and cancellation
 * @returns Promise that resolves after the specified delay
 */
export async function sleep(ms: number, options: SleepOptions = {}): Promise<void> {
  if (ms <= 0) {
    return;
  }

  const {
    jitter = false,
    jitterPercentage = 0.1,
    signal,
    reason = 'sleep',
  } = options;

  // Calculate jitter if enabled
  let delayMs = ms;
  if (jitter) {
    delayMs = addJitter(ms, jitterPercentage);
  }

  logger.trace(`Starting ${reason} for ${delayMs}ms`, {
    originalMs: ms,
    jitterMs: delayMs,
    jitter,
    jitterPercentage,
  });

  // Create the sleep promise
  const sleepPromise = new Promise<void>((resolve, reject) => {
    const timeout = setTimeout(() => {
      resolve();
    }, delayMs);

    if (signal) {
      const onAbort = () => {
        clearTimeout(timeout);
        reject(new Error(`Sleep aborted: ${signal.reason}`));
      };

      if (signal.aborted) {
        onAbort();
        return;
      }

      signal.addEventListener('abort', onAbort, { once: true });
    }
  });

  try {
    await sleepPromise;
    logger.trace(`Completed ${reason} after ${delayMs}ms`);
  } catch (error) {
    if (signal?.aborted) {
      logger.debug(`Sleep aborted during ${reason}: ${signal.reason}`);
    } else {
      logger.error(`Sleep interrupted during ${reason}`, error instanceof Error ? error : new Error(String(error)));
    }
    throw error;
  }
}

// =============================================================================
// Jitter Functions
// =============================================================================

/**
 * Adds jitter to a delay value
 * @param baseMs - Base delay in milliseconds
 * @param percentage - Jitter percentage (0-1)
 * @returns Delay with jitter applied
 */
export function addJitter(baseMs: number, percentage: number): number {
  if (percentage <= 0) {
    return baseMs;
  }

  const jitterMs = baseMs * percentage;
  const randomJitter = Math.random() * jitterMs - jitterMs / 2;
  return Math.max(0, Math.round(baseMs + randomJitter));
}

/**
 * Full jitter: random value between 0 and the delay
 */
export function fullJitter(baseMs: number): number {
  return Math.random() * baseMs;
}

/**
 * Equal jitter: delay/2 + random(0, delay/2)
 */
export function equalJitter(baseMs: number): number {
  return baseMs / 2 + Math.random() * (baseMs / 2);
}

/**
 * Decorrelated jitter: random between base delay and 3 * last delay
 */
export function decorrelatedJitter(baseMs: number, lastDelayMs?: number): number {
  if (lastDelayMs === undefined) {
    return fullJitter(baseMs);
  }
  return Math.random() * Math.min(baseMs, lastDelayMs * 3);
}

/**
 * Exponential jitter with full jitter strategy
 */
export function exponentialJitter(baseMs: number, attempt: number, capMs?: number): number {
  const exponentialMs = baseMs * Math.pow(2, attempt);
  const cappedMs = capMs ? Math.min(exponentialMs, capMs) : exponentialMs;
  return fullJitter(cappedMs);
}

/**
 * Advanced jitter calculation with different strategies
 */
export function calculateAdvancedJitter(options: AdvancedJitterOptions, attempt?: number, lastDelayMs?: number): number {
  const { strategy, baseMs, capMs, sigma } = options;

  let jitteredMs: number;

  switch (strategy) {
    case 'full':
      jitteredMs = fullJitter(baseMs);
      break;
    case 'equal':
      jitteredMs = equalJitter(baseMs);
      break;
    case 'decorrelated':
      jitteredMs = decorrelatedJitter(baseMs, lastDelayMs);
      break;
    case 'exponential':
      if (attempt === undefined) {
        throw new Error('Attempt number is required for exponential jitter strategy');
      }
      jitteredMs = exponentialJitter(baseMs, attempt, capMs);
      break;
    default:
      throw new Error(`Unknown jitter strategy: ${strategy}`);
  }

  // Apply cap if specified
  if (capMs && jitteredMs > capMs) {
    jitteredMs = capMs;
  }

  // Add decorrelated jitter if sigma is specified
  if (sigma && jitteredMs > 0) {
    const decorrelatedMs = Math.max(0, jitteredMs + (Math.random() - 0.5) * sigma);
    return capMs ? Math.min(decorrelatedMs, capMs) : decorrelatedMs;
  }

  return jitteredMs;
}

// =============================================================================
// Exponential Backoff Sleep
// =============================================================================

/**
 * Sleep with exponential backoff
 * @param attempt - Current attempt number (0-based)
 * @param options - Backoff configuration
 * @returns Promise that resolves after the calculated delay
 */
export async function exponentialBackoff(attempt: number, options: BackoffOptions): Promise<void> {
  const {
    baseDelay,
    maxDelay = 30000, // 30 seconds default max
    jitter = true,
    jitterPercentage = 0.1,
    signal,
    multiplier = 2,
  } = options;

  // Calculate exponential delay
  const exponentialDelay = baseDelay * Math.pow(multiplier, attempt);

  // Apply maximum delay cap
  const cappedDelay = Math.min(exponentialDelay, maxDelay);

  // Apply jitter if enabled
  const finalDelay = jitter
    ? addJitter(cappedDelay, jitterPercentage)
    : cappedDelay;

  logger.debug(`Exponential backoff: attempt ${attempt}, sleeping for ${finalDelay}ms`, {
    attempt,
    baseDelay,
    exponentialDelay,
    maxDelay,
    finalDelay,
    jitter,
    jitterPercentage,
    multiplier,
  });

  return sleep(finalDelay, {
    jitter: false, // Jitter already applied
    signal,
    reason: `exponential-backoff-attempt-${attempt}`,
  });
}

// =============================================================================
// Rate Limiting Sleep
// =============================================================================

/**
 * Sleep for rate limiting
 * @param operationsPerSecond - Maximum operations per second
 * @param currentOperations - Number of operations already performed
 * @param startTime - Start time of the rate limiting window
 * @param signal - Optional abort signal
 * @returns Promise that resolves when the next operation can be performed
 */
export async function rateLimitSleep(
  operationsPerSecond: number,
  currentOperations: number,
  startTime: number = Date.now(),
  signal?: AbortSignal
): Promise<void> {
  const intervalMs = 1000 / operationsPerSecond;
  const elapsedMs = Date.now() - startTime;
  const nextOperationTime = (currentOperations + 1) * intervalMs;
  const delayMs = Math.max(0, nextOperationTime - elapsedMs);

  logger.trace(`Rate limiting: delaying for ${delayMs}ms`, {
    operationsPerSecond,
    currentOperations,
    elapsedMs,
    nextOperationTime,
    delayMs,
  });

  return sleep(delayMs, {
    signal,
    reason: 'rate-limit',
  });
}

// =============================================================================
// Retry Delay Calculator
// =============================================================================

export interface RetryDelayOptions {
  attempt: number;
  baseDelay: number;
  maxDelay?: number;
  jitter?: boolean;
  jitterStrategy?: JitterStrategy;
  backoffMultiplier?: number;
  signal?: AbortSignal;
}

/**
 * Calculates delay for retry attempts with various strategies
 */
export async function calculateRetryDelay(options: RetryDelayOptions): Promise<number> {
  const {
    attempt,
    baseDelay,
    maxDelay = 30000,
    jitter = true,
    jitterStrategy = 'full',
    backoffMultiplier = 2,
  } = options;

  // Calculate base exponential delay
  const exponentialDelay = baseDelay * Math.pow(backoffMultiplier, attempt);
  const cappedDelay = Math.min(exponentialDelay, maxDelay);

  // Apply jitter strategy
  let finalDelay: number;
  if (jitter) {
    switch (jitterStrategy) {
      case 'full':
        finalDelay = fullJitter(cappedDelay);
        break;
      case 'equal':
        finalDelay = equalJitter(cappedDelay);
        break;
      case 'decorrelated':
        finalDelay = decorrelatedJitter(baseDelay, cappedDelay);
        break;
      case 'exponential':
        finalDelay = exponentialJitter(baseDelay, attempt, maxDelay);
        break;
      default:
        finalDelay = addJitter(cappedDelay, 0.1);
    }
  } else {
    finalDelay = cappedDelay;
  }

  logger.trace(`Calculated retry delay: ${finalDelay}ms`, {
    attempt,
    baseDelay,
    exponentialDelay,
    cappedDelay,
    finalDelay,
    jitter,
    jitterStrategy,
    backoffMultiplier,
  });

  return finalDelay;
}

// =============================================================================
// Adaptive Sleep
// =============================================================================

export interface AdaptiveSleepOptions {
  initialDelay: number;
  maxDelay: number;
  successMultiplier: number; // How much to reduce delay on success
  failureMultiplier: number; // How much to increase delay on failure
  minDelay: number;
  jitter?: boolean;
  signal?: AbortSignal;
}

/**
 * Adaptive sleep that adjusts based on success/failure feedback
 */
export class AdaptiveSleeper {
  private currentDelay: number;
  private options: AdaptiveSleepOptions;

  constructor(options: AdaptiveSleepOptions) {
    this.options = {
      jitter: true,
      ...options,
    };
    this.currentDelay = this.options.initialDelay;
  }

  /**
   * Sleeps for the current adaptive delay
   */
  async sleep(reason?: string): Promise<void> {
    const delay = this.options.jitter
      ? addJitter(this.currentDelay, 0.1)
      : this.currentDelay;

    logger.trace(`Adaptive sleep: ${delay}ms (current: ${this.currentDelay}ms)`, {
      currentDelay: this.currentDelay,
      actualDelay: delay,
      reason,
    });

    return sleep(delay, {
      jitter: false, // Jitter already applied if enabled
      signal: this.options.signal,
      reason: reason || 'adaptive-sleep',
    });
  }

  /**
   * Call this after a successful operation
   */
  recordSuccess(): void {
    const newDelay = Math.max(
      this.options.minDelay,
      this.currentDelay * this.options.successMultiplier
    );

    logger.debug(`Adaptive sleep: recording success, reducing delay`, {
      oldDelay: this.currentDelay,
      newDelay,
      successMultiplier: this.options.successMultiplier,
    });

    this.currentDelay = newDelay;
  }

  /**
   * Call this after a failed operation
   */
  recordFailure(): void {
    const newDelay = Math.min(
      this.options.maxDelay,
      this.currentDelay * this.options.failureMultiplier
    );

    logger.debug(`Adaptive sleep: recording failure, increasing delay`, {
      oldDelay: this.currentDelay,
      newDelay,
      failureMultiplier: this.options.failureMultiplier,
    });

    this.currentDelay = newDelay;
  }

  /**
   * Resets to initial delay
   */
  reset(): void {
    logger.debug(`Adaptive sleep: resetting to initial delay`, {
      oldDelay: this.currentDelay,
      newDelay: this.options.initialDelay,
    });

    this.currentDelay = this.options.initialDelay;
  }

  /**
   * Gets current delay
   */
  getCurrentDelay(): number {
    return this.currentDelay;
  }
}

/**
 * Factory function to create an adaptive sleeper
 */
export function createAdaptiveSleeper(options: AdaptiveSleepOptions): AdaptiveSleeper {
  return new AdaptiveSleeper(options);
}

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Creates a timeout promise that rejects after the specified duration
 */
export function createTimeout<T>(
  promise: Promise<T>,
  timeoutMs: number,
  timeoutMessage: string = 'Operation timed out'
): Promise<T> {
  const timeoutPromise = new Promise<never>((_, reject) => {
    setTimeout(() => {
      reject(new Error(timeoutMessage));
    }, timeoutMs);
  });

  return Promise.race([promise, timeoutPromise]);
}

/**
 * Sleep with periodic checks
 */
export async function sleepWithChecks(
  totalMs: number,
  checkIntervalMs: number = 1000,
  checkFn?: () => boolean | Promise<boolean>,
  signal?: AbortSignal
): Promise<void> {
  const startTime = Date.now();
  let remainingMs = totalMs;

  while (remainingMs > 0) {
    // Check if we should continue
    if (checkFn) {
      const shouldContinue = await checkFn();
      if (!shouldContinue) {
        logger.debug('Sleep with checks: check function returned false, exiting early');
        return;
      }
    }

    // Check for abort signal
    if (signal?.aborted) {
      throw new Error(`Sleep aborted: ${signal.reason}`);
    }

    // Calculate sleep duration for this iteration
    const currentSleepMs = Math.min(remainingMs, checkIntervalMs);
    await sleep(currentSleepMs, { signal, reason: 'sleep-with-checks' });

    remainingMs -= currentSleepMs;
  }
}

// =============================================================================
// Export All Functions
// =============================================================================

export default {
  sleep,
  addJitter,
  fullJitter,
  equalJitter,
  decorrelatedJitter,
  exponentialJitter,
  calculateAdvancedJitter,
  exponentialBackoff,
  rateLimitSleep,
  calculateRetryDelay,
  AdaptiveSleeper,
  createAdaptiveSleeper,
  createTimeout,
  sleepWithChecks,
};
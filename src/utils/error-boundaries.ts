/**
 * Comprehensive Error Boundary System for Async Operations
 * Provides robust error handling, recovery mechanisms, and monitoring for async operations
 * Prevents silent failures and ensures proper error propagation
 */

import { EventEmitter } from 'events';
import { logger, createComponentLogger } from './logger';

// =============================================================================
// Types and Interfaces
// =============================================================================

export enum ErrorSeverity {
  LOW = 'low',
  MEDIUM = 'medium',
  HIGH = 'high',
  CRITICAL = 'critical'
}

export enum ErrorCategory {
  NETWORK = 'network',
  DATABASE = 'database',
  WEBSOCKET = 'websocket',
  QUEUE = 'queue',
  VALIDATION = 'validation',
  SYSTEM = 'system',
  BUSINESS = 'business',
  TIMEOUT = 'timeout',
  UNKNOWN = 'unknown'
}

export interface ErrorMetadata {
  timestamp: Date;
  severity: ErrorSeverity;
  category: ErrorCategory;
  component: string;
  operation?: string;
  retryable: boolean;
  context?: Record<string, any>;
  stackTrace?: string;
  originalError?: Error;
}

export interface ErrorBoundaryConfig {
  enableGlobalHandlers: boolean;
  maxRetries: number;
  baseDelayMs: number;
  maxDelayMs: number;
  enableCircuitBreaker: boolean;
  circuitBreakerThreshold: number;
  circuitBreakerTimeoutMs: number;
  enableErrorAggregation: boolean;
  aggregationWindowMs: number;
  maxErrorsInWindow: number;
  enableMetrics: boolean;
  enableAlerting: boolean;
  alertThresholds: {
    errorRate: number;
    consecutiveErrors: number;
    criticalErrors: number;
  };
}

export interface CircuitBreakerState {
  isOpen: boolean;
  openAt?: number;
  failureCount: number;
  lastFailureTime?: number;
  nextRetryTime?: number;
}

export interface ErrorMetrics {
  totalErrors: number;
  errorsByCategory: Record<ErrorCategory, number>;
  errorsBySeverity: Record<ErrorSeverity, number>;
  errorRate: number;
  consecutiveErrors: number;
  lastErrorTime?: Date;
  circuitBreakerTrips: number;
  recoveryAttempts: number;
  successfulRecoveries: number;
}

export interface AsyncOperationOptions<T = any> {
  name?: string;
  component: string;
  category?: ErrorCategory;
  severity?: ErrorSeverity;
  retryable?: boolean;
  maxRetries?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  timeoutMs?: number;
  enableCircuitBreaker?: boolean;
  onRetry?: (error: Error, attempt: number) => void;
  onSuccess?: (result: T) => void;
  onError?: (error: Error) => void;
  context?: Record<string, any>;
}

// =============================================================================
// Error Boundary Implementation
// =============================================================================

export class ErrorBoundary extends EventEmitter {
  private config: ErrorBoundaryConfig;
  private logger = createComponentLogger('error-boundary');
  private circuitBreakers = new Map<string, CircuitBreakerState>();
  private errorMetrics = new Map<string, ErrorMetrics>();
  private errorHistory: Array<{ error: ErrorMetadata; id: string }> = [];
  private globalHandlersSetup = false;
  private aggregationWindow = new Map<string, number[]>();

  constructor(config?: Partial<ErrorBoundaryConfig>) {
    super();

    this.config = {
      enableGlobalHandlers: true,
      maxRetries: 3,
      baseDelayMs: 1000,
      maxDelayMs: 30000,
      enableCircuitBreaker: true,
      circuitBreakerThreshold: 5,
      circuitBreakerTimeoutMs: 60000,
      enableErrorAggregation: true,
      aggregationWindowMs: 300000, // 5 minutes
      maxErrorsInWindow: 50,
      enableMetrics: true,
      enableAlerting: true,
      alertThresholds: {
        errorRate: 0.1, // 10%
        consecutiveErrors: 10,
        criticalErrors: 3,
      },
      ...config,
    };

    if (this.config.enableGlobalHandlers) {
      this.setupGlobalHandlers();
    }

    this.logger.info('Error boundary initialized', {
      context: { config: this.config },
    });
  }

  /**
   * Sets up global error handlers for unhandled rejections and exceptions
   */
  private setupGlobalHandlers(): void {
    if (this.globalHandlersSetup) return;

    // Handle unhandled promise rejections
    const unhandledRejectionHandler = (reason: any, promise: Promise<any>) => {
      const error = reason instanceof Error ? reason : new Error(String(reason));
      const metadata: ErrorMetadata = {
        timestamp: new Date(),
        severity: ErrorSeverity.HIGH,
        category: ErrorCategory.UNKNOWN,
        component: 'global',
        operation: 'unhandled-promise-rejection',
        retryable: false,
        context: { promise: promise.toString() },
        stackTrace: error.stack,
        originalError: error,
      };

      this.handleError(error, metadata);
      this.logger.error('Unhandled promise rejection caught', error, {
        context: { promise: promise.toString() },
      });
    };

    // Handle uncaught exceptions
    const uncaughtExceptionHandler = (error: Error) => {
      const metadata: ErrorMetadata = {
        timestamp: new Date(),
        severity: ErrorSeverity.CRITICAL,
        category: ErrorCategory.SYSTEM,
        component: 'global',
        operation: 'uncaught-exception',
        retryable: false,
        stackTrace: error.stack,
        originalError: error,
      };

      this.handleError(error, metadata);
      this.logger.error('Uncaught exception caught', error);

      // Give time for logging then exit
      setTimeout(() => {
        process.exit(1);
      }, 1000);
    };

    process.on('unhandledRejection', unhandledRejectionHandler);
    process.on('uncaughtException', uncaughtExceptionHandler);

    this.globalHandlersSetup = true;
    this.logger.info('Global error handlers installed');
  }

  /**
   * Wraps an async operation with comprehensive error handling
   */
  async wrapAsync<T>(
    operation: () => Promise<T>,
    options: AsyncOperationOptions<T>
  ): Promise<T> {
    const {
      name = 'unknown-operation',
      component,
      category = ErrorCategory.UNKNOWN,
      severity = ErrorSeverity.MEDIUM,
      retryable = true,
      maxRetries = this.config.maxRetries,
      baseDelayMs = this.config.baseDelayMs,
      maxDelayMs = this.config.maxDelayMs,
      timeoutMs,
      enableCircuitBreaker = this.config.enableCircuitBreaker,
      onRetry,
      onSuccess,
      onError,
      context = {},
    } = options;

    const operationKey = `${component}:${name}`;

    // Check circuit breaker
    if (enableCircuitBreaker && this.isCircuitBreakerOpen(operationKey)) {
      const error = new Error(`Circuit breaker is open for ${operationKey}`);
      const metadata: ErrorMetadata = {
        timestamp: new Date(),
        severity: ErrorSeverity.HIGH,
        category: ErrorCategory.SYSTEM,
        component,
        operation: name,
        retryable: false,
        context,
        originalError: error,
      };

      this.handleError(error, metadata);
      throw error;
    }

    let lastError: Error | null = null;
    let attempt = 0;

    while (attempt <= maxRetries) {
      try {
        const startTime = Date.now();

        // Apply timeout if specified
        const operationPromise = operation();
        const result = timeoutMs
          ? await this.withTimeout(operationPromise, timeoutMs)
          : await operationPromise;

        // Record success metrics
        this.recordSuccess(operationKey);

        // Reset circuit breaker on success
        if (enableCircuitBreaker) {
          this.resetCircuitBreaker(operationKey);
        }

        // Call success callback
        if (onSuccess) {
          try {
            onSuccess(result);
          } catch (callbackError) {
            this.logger.warn('Success callback failed', callbackError instanceof Error ? callbackError : new Error(String(callbackError)));
          }
        }

        this.logger.debug('Async operation completed successfully', {
          context: {
            operation: name,
            component,
            attempt,
            duration: Date.now() - startTime,
          },
        });

        return result;

      } catch (error) {
        lastError = error instanceof Error ? error : new Error(String(error));
        attempt++;

        const metadata: ErrorMetadata = {
          timestamp: new Date(),
          severity,
          category,
          component,
          operation: name,
          retryable: retryable && attempt <= maxRetries,
          context: { ...context, attempt, maxRetries },
          stackTrace: lastError.stack,
          originalError: lastError,
        };

        this.handleError(lastError, metadata);

        // Call error callback
        if (onError) {
          try {
            onError(lastError);
          } catch (callbackError) {
            this.logger.warn('Error callback failed', callbackError instanceof Error ? callbackError : new Error(String(callbackError)));
          }
        }

        // Check if we should retry
        if (retryable && attempt <= maxRetries) {
          // Update circuit breaker
          if (enableCircuitBreaker) {
            this.recordFailure(operationKey);
          }

          // Call retry callback
          if (onRetry) {
            try {
              onRetry(lastError, attempt);
            } catch (callbackError) {
              this.logger.warn('Retry callback failed', callbackError instanceof Error ? callbackError : new Error(String(callbackError)));
            }
          }

          // Calculate delay with exponential backoff
          const delay = Math.min(
            baseDelayMs * Math.pow(2, attempt - 1),
            maxDelayMs
          );

          this.logger.info('Retrying async operation', {
            context: {
              operation: name,
              component,
              attempt,
              maxRetries,
              delay,
            },
          });

          await this.sleep(delay);
        } else {
          // Update circuit breaker on final failure
          if (enableCircuitBreaker) {
            this.recordFailure(operationKey);
          }
          break;
        }
      }
    }

    // All retries exhausted
    this.logger.error('Async operation failed after all retries', lastError!, {
      context: {
        operation: name,
        component,
        attempts: attempt,
        maxRetries,
      },
    });

    throw lastError!;
  }

  /**
   * Wraps a callback-based function with error handling
   */
  wrapCallback<T extends any[]>(
    fn: (...args: T) => void,
    options: Omit<AsyncOperationOptions, 'timeoutMs'>
  ): (...args: T) => void {
    return (...args: T) => {
      try {
        const result = fn(...args);

        // Handle if function returns a promise
        if (result != null && typeof result === 'object' && typeof (result as any).then === 'function') {
          this.wrapAsync(() => result as any, options).catch(error => {
            // Error is already handled by wrapAsync
            this.logger.debug('Callback promise error handled by boundary', {
              context: { operation: options.name, error: error.message },
            });
          });
        }
      } catch (error) {
        const errorObj = error instanceof Error ? error : new Error(String(error));
        const metadata: ErrorMetadata = {
          timestamp: new Date(),
          severity: options.severity || ErrorSeverity.MEDIUM,
          category: options.category || ErrorCategory.UNKNOWN,
          component: options.component,
          operation: options.name,
          retryable: false,
          context: options.context,
          stackTrace: errorObj.stack,
          originalError: errorObj,
        };

        this.handleError(errorObj, metadata);
      }
    };
  }

  /**
   * Wraps setTimeout with error boundary
   */
  wrapTimeout(
    callback: () => void,
    delayMs: number,
    options: Omit<AsyncOperationOptions, 'timeoutMs' | 'retryable' | 'maxRetries'>
  ): NodeJS.Timeout {
    const wrappedCallback = this.wrapCallback(callback, {
      ...options,
      retryable: false,
      maxRetries: 0,
    });

    return setTimeout(wrappedCallback, delayMs);
  }

  /**
   * Wraps setInterval with error boundary
   */
  wrapInterval(
    callback: () => void,
    delayMs: number,
    options: Omit<AsyncOperationOptions, 'timeoutMs' | 'retryable' | 'maxRetries'>
  ): NodeJS.Timeout {
    const wrappedCallback = this.wrapCallback(callback, {
      ...options,
      retryable: false,
      maxRetries: 0,
    });

    return setInterval(wrappedCallback, delayMs);
  }

  /**
   * Adds timeout to a promise
   */
  private async withTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T> {
    const timeoutPromise = new Promise<never>((_, reject) => {
      setTimeout(() => {
        reject(new Error(`Operation timed out after ${timeoutMs}ms`));
      }, timeoutMs);
    });

    return Promise.race([promise, timeoutPromise]);
  }

  /**
   * Handles an error with the boundary system
   */
  private handleError(error: Error, metadata: ErrorMetadata): void {
    const errorId = `error-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;

    // Store error
    this.errorHistory.push({ error: metadata, id: errorId });
    if (this.errorHistory.length > 1000) {
      this.errorHistory = this.errorHistory.slice(-500); // Keep last 500 errors
    }

    // Update metrics
    this.updateMetrics(metadata);

    // Check error aggregation
    if (this.config.enableErrorAggregation) {
      this.checkErrorAggregation(metadata);
    }

    // Check alerting thresholds
    if (this.config.enableAlerting) {
      this.checkAlertThresholds(metadata);
    }

    // Emit error event
    this.emit('error', {
      id: errorId,
      error,
      metadata,
    });

    // Log based on severity
    switch (metadata.severity) {
      case ErrorSeverity.CRITICAL:
        this.logger.error('Critical error occurred', error, { context: metadata });
        break;
      case ErrorSeverity.HIGH:
        this.logger.error('High severity error occurred', error, { context: metadata });
        break;
      case ErrorSeverity.MEDIUM:
        this.logger.warn('Medium severity error occurred', { context: metadata });
        break;
      case ErrorSeverity.LOW:
        this.logger.debug('Low severity error occurred', { context: metadata });
        break;
    }
  }

  /**
   * Updates error metrics
   */
  private updateMetrics(metadata: ErrorMetadata): void {
    const key = metadata.component;

    if (!this.errorMetrics.has(key)) {
      this.errorMetrics.set(key, {
        totalErrors: 0,
        errorsByCategory: {} as Record<ErrorCategory, number>,
        errorsBySeverity: {} as Record<ErrorSeverity, number>,
        errorRate: 0,
        consecutiveErrors: 0,
        circuitBreakerTrips: 0,
        recoveryAttempts: 0,
        successfulRecoveries: 0,
      });
    }

    const metrics = this.errorMetrics.get(key)!;

    metrics.totalErrors++;
    metrics.errorsByCategory[metadata.category] = (metrics.errorsByCategory[metadata.category] || 0) + 1;
    metrics.errorsBySeverity[metadata.severity] = (metrics.errorsBySeverity[metadata.severity] || 0) + 1;
    metrics.lastErrorTime = metadata.timestamp;
    metrics.consecutiveErrors++;
  }

  /**
   * Records a successful operation
   */
  private recordSuccess(operationKey: string): void {
    const metrics = this.errorMetrics.get(operationKey.split(':')[0]);
    if (metrics) {
      metrics.consecutiveErrors = 0;
      metrics.successfulRecoveries++;
    }
  }

  /**
   * Checks if circuit breaker is open
   */
  private isCircuitBreakerOpen(operationKey: string): boolean {
    if (!this.config.enableCircuitBreaker) return false;

    const breaker = this.circuitBreakers.get(operationKey);
    if (!breaker) return false;

    if (!breaker.isOpen) return false;

    const now = Date.now();

    // Check if we should try again
    if (breaker.nextRetryTime && now >= breaker.nextRetryTime) {
      this.resetCircuitBreaker(operationKey);
      return false;
    }

    return true;
  }

  /**
   * Records a failure for circuit breaker
   */
  private recordFailure(operationKey: string): void {
    if (!this.config.enableCircuitBreaker) return;

    const breaker = this.circuitBreakers.get(operationKey) || {
      isOpen: false,
      failureCount: 0,
    };

    breaker.failureCount++;
    breaker.lastFailureTime = Date.now();

    if (breaker.failureCount >= this.config.circuitBreakerThreshold) {
      breaker.isOpen = true;
      breaker.openAt = Date.now();
      breaker.nextRetryTime = Date.now() + this.config.circuitBreakerTimeoutMs;

      const metrics = this.errorMetrics.get(operationKey.split(':')[0]);
      if (metrics) {
        metrics.circuitBreakerTrips++;
      }

      this.logger.warn('Circuit breaker tripped', {
        context: {
          operationKey,
          failureCount: breaker.failureCount,
          threshold: this.config.circuitBreakerThreshold,
          timeoutMs: this.config.circuitBreakerTimeoutMs,
        },
      });

      this.emit('circuit-breaker-tripped', { operationKey, breaker });
    }

    this.circuitBreakers.set(operationKey, breaker);
  }

  /**
   * Resets circuit breaker
   */
  private resetCircuitBreaker(operationKey: string): void {
    const breaker = this.circuitBreakers.get(operationKey);
    if (breaker && breaker.isOpen) {
      const metrics = this.errorMetrics.get(operationKey.split(':')[0]);
      if (metrics) {
        metrics.recoveryAttempts++;
      }

      this.logger.info('Circuit breaker reset', {
        context: { operationKey },
      });

      this.emit('circuit-breaker-reset', { operationKey });
    }

    this.circuitBreakers.set(operationKey, {
      isOpen: false,
      failureCount: 0,
    });
  }

  /**
   * Checks error aggregation
   */
  private checkErrorAggregation(metadata: ErrorMetadata): void {
    const key = `${metadata.component}:${metadata.category}`;
    const now = Date.now();
    const window = this.aggregationWindow.get(key) || [];

    // Add current error timestamp
    window.push(now);

    // Remove old timestamps outside the window
    const cutoff = now - this.config.aggregationWindowMs;
    const recentErrors = window.filter(timestamp => timestamp > cutoff);

    this.aggregationWindow.set(key, recentErrors);

    // Check if we've exceeded the threshold
    if (recentErrors.length > this.config.maxErrorsInWindow) {
      this.logger.warn('Error aggregation threshold exceeded', {
        context: {
          component: metadata.component,
          category: metadata.category,
          errorCount: recentErrors.length,
          threshold: this.config.maxErrorsInWindow,
          windowMs: this.config.aggregationWindowMs,
        },
      });

      this.emit('error-aggregation-exceeded', {
        component: metadata.component,
        category: metadata.category,
        errorCount: recentErrors.length,
        threshold: this.config.maxErrorsInWindow,
      });
    }
  }

  /**
   * Checks alerting thresholds
   */
  private checkAlertThresholds(metadata: ErrorMetadata): void {
    const metrics = this.errorMetrics.get(metadata.component);
    if (!metrics) return;

    // Check consecutive errors
    if (metrics.consecutiveErrors >= this.config.alertThresholds.consecutiveErrors) {
      this.emit('alert:consecutive-errors', {
        component: metadata.component,
        count: metrics.consecutiveErrors,
        threshold: this.config.alertThresholds.consecutiveErrors,
      });
    }

    // Check critical errors
    if (metadata.severity === ErrorSeverity.CRITICAL) {
      const criticalCount = metrics.errorsBySeverity[ErrorSeverity.CRITICAL] || 0;
      if (criticalCount >= this.config.alertThresholds.criticalErrors) {
        this.emit('alert:critical-errors', {
          component: metadata.component,
          count: criticalCount,
          threshold: this.config.alertThresholds.criticalErrors,
        });
      }
    }

    // Check error rate (simplified calculation)
    const totalOps = metrics.totalErrors + metrics.successfulRecoveries;
    if (totalOps > 0) {
      metrics.errorRate = metrics.totalErrors / totalOps;
      if (metrics.errorRate >= this.config.alertThresholds.errorRate) {
        this.emit('alert:error-rate', {
          component: metadata.component,
          errorRate: metrics.errorRate,
          threshold: this.config.alertThresholds.errorRate,
        });
      }
    }
  }

  /**
   * Sleep utility for delays
   */
  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  /**
   * Gets error metrics for a component
   */
  getMetrics(component?: string): Map<string, ErrorMetrics> {
    if (component) {
      const metrics = this.errorMetrics.get(component);
      return metrics ? new Map([[component, metrics]]) : new Map();
    }
    return new Map(this.errorMetrics);
  }

  /**
   * Gets circuit breaker state
   */
  getCircuitBreaker(operationKey?: string): Map<string, CircuitBreakerState> {
    if (operationKey) {
      const breaker = this.circuitBreakers.get(operationKey);
      return breaker ? new Map([[operationKey, breaker]]) : new Map();
    }
    return new Map(this.circuitBreakers);
  }

  /**
   * Gets recent errors
   */
  getRecentErrors(limit: number = 100): Array<{ error: ErrorMetadata; id: string }> {
    return this.errorHistory.slice(-limit);
  }

  /**
   * Resets metrics for a component
   */
  resetMetrics(component: string): void {
    this.errorMetrics.delete(component);

    // Reset circuit breakers for this component
    for (const [key, breaker] of this.circuitBreakers.entries()) {
      if (key.startsWith(component + ':')) {
        this.circuitBreakers.delete(key);
      }
    }

    this.logger.info('Metrics reset for component', { context: { component } });
  }

  /**
   * Cleanup method
   */
  destroy(): void {
    // Remove global handlers
    if (this.globalHandlersSetup) {
      process.removeAllListeners('unhandledRejection');
      process.removeAllListeners('uncaughtException');
      this.globalHandlersSetup = false;
    }

    // Clear data structures
    this.circuitBreakers.clear();
    this.errorMetrics.clear();
    this.errorHistory = [];
    this.aggregationWindow.clear();

    this.removeAllListeners();
    this.logger.info('Error boundary destroyed');
  }
}

// =============================================================================
// Default Instance and Utilities
// =============================================================================

let defaultErrorBoundary: ErrorBoundary | null = null;

/**
 * Gets the default error boundary instance
 */
export function getErrorBoundary(config?: Partial<ErrorBoundaryConfig>): ErrorBoundary {
  if (!defaultErrorBoundary) {
    defaultErrorBoundary = new ErrorBoundary(config);
  }
  return defaultErrorBoundary;
}

/**
 * Decorator for adding error boundaries to class methods
 */
export function withErrorBoundary(options: AsyncOperationOptions) {
  return function (target: any, propertyName: string, descriptor: PropertyDescriptor) {
    const method = descriptor.value;

    descriptor.value = async function (...args: any[]) {
      const errorBoundary = getErrorBoundary();

      return errorBoundary.wrapAsync(
        () => method.apply(this, args),
        {
          ...options,
          component: options.component || target.constructor.name,
          name: options.name || propertyName, // Correct operation name
          context: {
            ...options.context,
            className: target.constructor.name,
            methodName: propertyName,
            args: args.length,
          },
        }
      );
    };

    return descriptor;
  };
}

/**
 * Higher-order function for wrapping async functions
 */
export function createSafeAsync<T extends any[], R>(
  fn: (...args: T) => Promise<R>,
  options: AsyncOperationOptions<R>
): (...args: T) => Promise<R> {
  const errorBoundary = getErrorBoundary();

  return (...args: T) => {
    return errorBoundary.wrapAsync(
      () => fn(...args),
      {
        ...options,
        context: {
          ...options.context,
          args: args.length,
        },
      }
    );
  };
}

/**
 * Safe setTimeout wrapper
 */
export function safeSetTimeout(
  callback: () => void,
  delayMs: number,
  options: Omit<AsyncOperationOptions, 'timeoutMs' | 'retryable' | 'maxRetries'> = { component: 'unknown' }
): NodeJS.Timeout {
  const errorBoundary = getErrorBoundary();
  return errorBoundary.wrapTimeout(callback, delayMs, options);
}

/**
 * Safe setInterval wrapper
 */
export function safeSetInterval(
  callback: () => void,
  delayMs: number,
  options: Omit<AsyncOperationOptions, 'timeoutMs' | 'retryable' | 'maxRetries'> = { component: 'unknown' }
): NodeJS.Timeout {
  const errorBoundary = getErrorBoundary();
  return errorBoundary.wrapInterval(callback, delayMs, options);
}

/**
 * Safe event listener wrapper
 */
export function safeEventListener(
  emitter: EventEmitter,
  event: string,
  listener: (...args: any[]) => void,
  options: AsyncOperationOptions = { component: 'event-listener' }
): void {
  const errorBoundary = getErrorBoundary();
  const wrappedListener = errorBoundary.wrapCallback(listener, options);

  emitter.on(event, wrappedListener);
}

// =============================================================================
// Exports
// =============================================================================

export default {
  ErrorBoundary,
  getErrorBoundary,
  withErrorBoundary,
  createSafeAsync,
  safeSetTimeout,
  safeSetInterval,
  safeEventListener,
  ErrorSeverity,
  ErrorCategory,
};
/**
 * Error Handling Initialization
 * Sets up comprehensive error handling for the entire application
 * Should be imported and called at application startup
 */

import { getErrorBoundary, ErrorCategory, ErrorSeverity } from './error-boundaries';
import { getGlobalErrorHandler, RecoveryStrategy } from './global-error-handler';
import { logger, createComponentLogger } from './logger';

// =============================================================================
// Error Initialization Configuration
// =============================================================================

export interface ErrorInitConfig {
  enableGlobalHandlers: boolean;
  enableRecoveryStrategies: boolean;
  enableCustomRecovery: boolean;
  component?: string;
  logLevel?: 'debug' | 'info' | 'warn' | 'error';
}

// =============================================================================
// Default Recovery Strategies
// =============================================================================

const defaultRecoveryStrategies: RecoveryStrategy[] = [
  {
    name: 'websocket-reconnection',
    condition: (error, context) => {
      return error.message.includes('WebSocket') ||
             error.message.includes('ECONNRESET') ||
             error.message.includes('socket hang up') ||
             context.component === 'live-mode';
    },
    action: async (error, context) => {
      logger.info('WebSocket reconnection recovery triggered', {
        context: { error: error.message, component: context.component },
      });

      // Emit recovery event for components to handle
      const globalHandler = getGlobalErrorHandler();
      globalHandler.emit('websocket-reconnect-required', { error, context });
    },
    priority: 9,
  },

  {
    name: 'queue-recovery',
    condition: (error, context) => {
      return error.message.includes('queue') ||
             error.message.includes('bullmq') ||
             error.message.includes('job') ||
             context.component?.includes('worker') ||
             context.component?.includes('queue');
    },
    action: async (error, context) => {
      logger.info('Queue recovery triggered', {
        context: { error: error.message, component: context.component },
      });

      const globalHandler = getGlobalErrorHandler();
      globalHandler.emit('queue-recovery-required', { error, context });
    },
    priority: 8,
  },

  {
    name: 'database-reconnection',
    condition: (error, context) => {
      return error.message.includes('Redis') ||
             error.message.includes('connection') ||
             error.message.includes('ECONNREFUSED') ||
             error.message.includes('timeout');
    },
    action: async (error, context) => {
      logger.info('Database reconnection recovery triggered', {
        context: { error: error.message, component: context.component },
      });

      // Wait briefly before allowing retry
      await new Promise(resolve => setTimeout(resolve, 2000));

      const globalHandler = getGlobalErrorHandler();
      globalHandler.emit('database-reconnect-required', { error, context });
    },
    priority: 7,
  },

  {
    name: 'memory-cleanup',
    condition: (error, context) => {
      return error.message.includes('memory') ||
             error.message.includes('heap') ||
             error.message.includes('out of memory') ||
             (process.memoryUsage().heapUsed / process.memoryUsage().heapTotal) > 0.85;
    },
    action: async (error, context) => {
      logger.warn('Memory cleanup recovery triggered', {
        context: {
          error: error.message,
          component: context.component,
          memoryUsage: process.memoryUsage(),
        },
      });

      // Force garbage collection if available
      if (global.gc) {
        global.gc();
        logger.info('Forced garbage collection');
      }

      const globalHandler = getGlobalErrorHandler();
      globalHandler.emit('memory-cleanup-completed', { context });
    },
    priority: 10,
  },

  {
    name: 'circuit-breaker-reset',
    condition: (error, context) => {
      return error.message.includes('circuit breaker') ||
             context.consecutiveErrors > 5;
    },
    action: async (error, context) => {
      logger.info('Circuit breaker reset recovery triggered', {
        context: { error: error.message, component: context.component },
      });

      const errorBoundary = getErrorBoundary();
      // Reset circuit breakers for this component
      if (context.component) {
        errorBoundary.resetMetrics(context.component);
      }

      const globalHandler = getGlobalErrorHandler();
      globalHandler.emit('circuit-breaker-reset-completed', { context });
    },
    priority: 6,
  },
];

// =============================================================================
// Error Initialization
// =============================================================================

/**
 * Initializes comprehensive error handling for the application
 * Should be called at application startup before other components
 */
export function initializeErrorHandling(config?: Partial<ErrorInitConfig>): {
  errorBoundary: ReturnType<typeof getErrorBoundary>;
  globalErrorHandler: ReturnType<typeof getGlobalErrorHandler>;
} {
  const logger = createComponentLogger('error-init');

  const initConfig: ErrorInitConfig = {
    enableGlobalHandlers: true,
    enableRecoveryStrategies: true,
    enableCustomRecovery: true,
    component: 'application',
    logLevel: 'info',
    ...config,
  };

  logger.info('Initializing comprehensive error handling', {
    context: { config: initConfig },
  });

  // Initialize global error handler
  const globalErrorHandler = getGlobalErrorHandler({
    enableGracefulShutdown: true,
    shutdownTimeoutMs: 10000,
    maxErrorHistory: 500,
    enableErrorDigest: true,
    errorDigestIntervalMs: 300000, // 5 minutes
    enableHealthCheck: true,
    healthCheckIntervalMs: 60000, // 1 minute
    enableMetrics: true,
    metricsIntervalMs: 30000, // 30 seconds
    enableRecovery: initConfig.enableRecoveryStrategies,
    maxRecoveryAttempts: 3,
    recoveryDelayMs: 5000,
  });

  // Initialize error boundary
  const errorBoundary = getErrorBoundary({
    enableGlobalHandlers: initConfig.enableGlobalHandlers,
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
      errorRate: 0.05, // 5%
      consecutiveErrors: 10,
      criticalErrors: 3,
    },
  });

  // Set up recovery strategies if enabled
  if (initConfig.enableRecoveryStrategies) {
    logger.info('Adding default recovery strategies', {
      context: { count: defaultRecoveryStrategies.length },
    });

    defaultRecoveryStrategies.forEach(strategy => {
      globalErrorHandler.addRecoveryStrategy(strategy);
    });
  }

  // Set up custom recovery handlers for global error events
  if (initConfig.enableCustomRecovery) {
    setupCustomRecoveryHandlers(globalErrorHandler, errorBoundary);
  }

  // Set up error monitoring and alerts
  setupErrorMonitoring(globalErrorHandler, errorBoundary);

  logger.info('Error handling initialization completed', {
    context: {
      globalHandlersEnabled: initConfig.enableGlobalHandlers,
      recoveryStrategiesEnabled: initConfig.enableRecoveryStrategies,
      customRecoveryEnabled: initConfig.enableCustomRecovery,
    },
  });

  return {
    errorBoundary,
    globalErrorHandler,
  };
}

/**
 * Sets up custom recovery handlers for global error events
 */
function setupCustomRecoveryHandlers(
  globalErrorHandler: ReturnType<typeof getGlobalErrorHandler>,
  errorBoundary: ReturnType<typeof getErrorBoundary>
): void {
  const logger = createComponentLogger('custom-recovery');

  // Handle WebSocket reconnection requirements
  globalErrorHandler.on('websocket-reconnect-required', ({ error, context }) => {
    logger.info('WebSocket reconnection required', {
      context: { component: context.component, error: error.message },
    });

    // Emit to application layer for specific handling
    globalErrorHandler.emit('application-recovery', {
      type: 'websocket-reconnect',
      component: context.component,
      error,
    });
  });

  // Handle queue recovery requirements
  globalErrorHandler.on('queue-recovery-required', ({ error, context }) => {
    logger.info('Queue recovery required', {
      context: { component: context.component, error: error.message },
    });

    globalErrorHandler.emit('application-recovery', {
      type: 'queue-recovery',
      component: context.component,
      error,
    });
  });

  // Handle database reconnection requirements
  globalErrorHandler.on('database-reconnect-required', ({ error, context }) => {
    logger.info('Database reconnection required', {
      context: { component: context.component, error: error.message },
    });

    globalErrorHandler.emit('application-recovery', {
      type: 'database-reconnect',
      component: context.component,
      error,
    });
  });

  // Handle circuit breaker events
  errorBoundary.on('circuit-breaker-tripped', ({ operationKey, breaker }) => {
    logger.warn('Circuit breaker tripped', {
      context: { operationKey, failureCount: breaker.failureCount },
    });

    globalErrorHandler.emit('application-recovery', {
      type: 'circuit-breaker-tripped',
      operationKey,
      breaker,
    });
  });

  errorBoundary.on('circuit-breaker-reset', ({ operationKey }) => {
    logger.info('Circuit breaker reset', {
      context: { operationKey },
    });

    globalErrorHandler.emit('application-recovery', {
      type: 'circuit-breaker-reset',
      operationKey,
    });
  });

  // Handle error aggregation alerts
  errorBoundary.on('error-aggregation-exceeded', ({ component, category, errorCount, threshold }) => {
    logger.error('Error aggregation threshold exceeded', {
      context: { component, category, errorCount, threshold },
    });

    globalErrorHandler.emit('application-alert', {
      type: 'error-aggregation',
      severity: 'high',
      component,
      category,
      errorCount,
      threshold,
    });
  });
}

/**
 * Sets up error monitoring and alerting
 */
function setupErrorMonitoring(
  globalErrorHandler: ReturnType<typeof getGlobalErrorHandler>,
  errorBoundary: ReturnType<typeof getErrorBoundary>
): void {
  const logger = createComponentLogger('error-monitoring');

  // Monitor error digests
  globalErrorHandler.on('error-digest', (digest) => {
    logger.info('Error digest generated', {
      context: {
        totalErrors: digest.totalErrors,
        topErrorsCount: digest.topErrors.length,
        memoryUsageMb: Math.round(digest.systemHealth.memoryUsage.heapUsed / 1024 / 1024),
      },
    });
  });

  // Monitor health checks
  globalErrorHandler.on('health-check', (health) => {
    if (health.status !== 'healthy') {
      logger.warn('System health degraded', {
        context: {
          status: health.status,
          score: health.score,
          issues: health.issues.length,
        },
      });
    }
  });

  // Monitor metrics
  globalErrorHandler.on('metrics', (metrics) => {
    // Log metrics at debug level to avoid noise
    logger.debug('System metrics collected', {
      context: {
        uptime: Math.round(metrics.uptime),
        memoryUsageMb: Math.round(metrics.memoryUsage.heapUsed / 1024 / 1024),
        consecutiveErrors: metrics.consecutiveErrors,
      },
    });
  });

  // Monitor recovery events
  globalErrorHandler.on('recovery-successful', ({ error, strategy, attempt }) => {
    logger.info('Error recovery successful', {
      context: {
        strategy,
        attempt,
        error: error.message,
      },
    });
  });

  globalErrorHandler.on('recovery-failed', ({ error, recoveryError, strategy, attempt }) => {
    logger.error('Error recovery failed', recoveryError instanceof Error ? recoveryError : new Error(String(recoveryError)), {
      context: {
        strategy,
        attempt,
        originalError: error.message,
      },
    });
  });
}

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Gets current error handling status
 */
export function getErrorHandlingStatus(): {
  globalHandler: any;
  errorBoundary: any;
  systemHealth: any;
} {
  const globalHandler = getGlobalErrorHandler();
  const errorBoundary = getErrorBoundary();

  return {
    globalHandler: {
      errorHistorySize: globalHandler.getErrorHistory().length,
      recoveryStrategies: globalHandler.getRecoveryStrategies().length,
    },
    errorBoundary: {
      metrics: errorBoundary.getMetrics(),
      circuitBreakers: errorBoundary.getCircuitBreaker(),
      recentErrors: errorBoundary.getRecentErrors(10),
    },
    systemHealth: globalHandler.getSystemHealth(),
  };
}

/**
 * Gracefully shuts down error handling
 */
export async function shutdownErrorHandling(): Promise<void> {
  const logger = createComponentLogger('error-shutdown');

  logger.info('Shutting down error handling');

  try {
    const globalErrorHandler = getGlobalErrorHandler();
    globalErrorHandler.destroy();

    logger.info('Error handling shutdown completed');
  } catch (error) {
    logger.error('Error during error handling shutdown', error instanceof Error ? error : new Error(String(error)));
  }
}

// =============================================================================
// Exports
// =============================================================================

export default {
  initializeErrorHandling,
  getErrorHandlingStatus,
  shutdownErrorHandling,
  defaultRecoveryStrategies,
};
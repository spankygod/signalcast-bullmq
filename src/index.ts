/**
 * Main orchestrator for the prediction market ingestion system
 * Uses the new architecture with bootstrap and live modes coordinated by ingestion controller
 * Provides production-ready startup, graceful shutdown, and monitoring
 */

import 'dotenv/config';

import { createIngestionController, IngestionController, IngestionMode } from './services/ingestion.controller';
import { startServer, setIngestionController } from './server';
import { getEnv } from './config/env';
import { logger as rootLogger } from './utils/logger';
import { createComponentLogger } from './utils/logger';
import { validateRequiredEnv } from './config/env';
import { sleep } from './utils/sleep';
import { IngestionError } from './types';
import { initializeErrorHandling, getErrorHandlingStatus } from './utils/error-init';
import { getErrorBoundary, ErrorCategory, ErrorSeverity } from './utils/error-boundaries';

// =============================================================================
// Application Configuration
// =============================================================================

const logger = createComponentLogger('main');

// Graceful shutdown configuration
const SHUTDOWN_TIMEOUT = 30000; // 30 seconds
const HEALTH_CHECK_INTERVAL = 30000; // 30 seconds

// =============================================================================
// Global Variables
// =============================================================================

let ingestionController: IngestionController | null = null;
let isShuttingDown = false;
let webServer: any = null;

// Initialize comprehensive error handling at startup
const { errorBoundary, globalErrorHandler } = initializeErrorHandling({
  enableGlobalHandlers: true,
  enableRecoveryStrategies: true,
  enableCustomRecovery: true,
  component: 'main-application',
  logLevel: 'info',
});

// =============================================================================
// Signal Handlers for Graceful Shutdown
// =============================================================================

/**
 * Sets up signal handlers for graceful shutdown (complements global error handler)
 */
function setupSignalHandlers(): void {
  const shutdown = async (signal: string) => {
    if (isShuttingDown) {
      logger.warn(`Shutdown already in progress, ignoring ${signal}`);
      return;
    }

    isShuttingDown = true;
    logger.info(`Received ${signal}, starting graceful shutdown`);

    try {
      await performGracefulShutdown();
      logger.info('Graceful shutdown completed successfully');
      process.exit(0);
    } catch (error) {
      logger.error('Graceful shutdown failed', error instanceof Error ? error : new Error(String(error)));
      process.exit(1);
    }
  };

  // Register signal handlers (global handlers are already set up in error-init)
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));

  logger.info('Application signal handlers configured');
}

// =============================================================================
// Application Startup
// =============================================================================

/**
 * Validates the application environment and configuration
 */
async function validateApplication(): Promise<void> {
  logger.info('Validating application configuration');

  // Validate environment variables
  const envValidation = validateRequiredEnv();
  if (!envValidation.isValid) {
    throw new IngestionError(
      `Environment validation failed:\n${envValidation.errors.join('\n')}`,
      'ENV_VALIDATION_FAILED'
    );
  }

  const env = getEnv();

  // Log key configuration (without sensitive data)
  logger.info('Application configuration validated', {
    context: {
      nodeEnv: env.NODE_ENV,
      redisHost: env.REDIS_HOST,
      redisPort: env.REDIS_PORT,
      polymarketUrl: env.POLYMARKET_BASE_URL,
      logLevel: env.LOG_LEVEL,
      enableEventProcessing: env.ENABLE_EVENT_PROCESSING,
      enableMarketProcessing: env.ENABLE_MARKET_PROCESSING,
      // enableSemanticAnalysis: env.ENABLE_SEMANTIC_ANALYSIS, // REMOVED - tables don't exist
    },
  });
}

/**
 * Determines the ingestion mode based on environment and command line arguments
 */
function determineIngestionMode(): IngestionMode {
  const env = getEnv();
  const args = process.argv.slice(2);

  // Check command line arguments first
  if (args.includes('--bootstrap') || args.includes('-b')) {
    return 'bootstrap';
  }

  if (args.includes('--live') || args.includes('-l')) {
    return 'live';
  }

  if (args.includes('--hybrid') || args.includes('-h')) {
    return 'hybrid';
  }

  if (args.includes('--disabled') || args.includes('-d')) {
    return 'disabled';
  }

  // Check environment variable
  const modeFromEnv = process.env.INGESTION_MODE?.toLowerCase() as IngestionMode;
  if (modeFromEnv && ['bootstrap', 'live', 'hybrid', 'disabled'].includes(modeFromEnv)) {
    return modeFromEnv;
  }

  // Default to hybrid for production, live for development
  return env.NODE_ENV === 'production' ? 'hybrid' : 'live';
}

/**
 * Creates and configures the ingestion controller
 */
async function createAndConfigureController(mode: IngestionMode): Promise<IngestionController> {
  logger.info(`Creating ingestion controller with mode: ${mode}`);

  const env = getEnv();

  const controllerConfig = {
    mode,

    // Bootstrap configuration
    bootstrap: {
      batchSize: env.INGESTION_BATCH_SIZE,
      apiDelayMs: env.INGESTION_API_DELAY_MS, // Use from env (1200ms)
      maxRetries: env.INGESTION_MAX_RETRIES,
      retryDelayMs: env.INGESTION_RETRY_DELAY_MS,
      enableRateLimiting: true,
      fetchMarkets: env.ENABLE_MARKET_PROCESSING,
      fetchActiveOnly: false,
      enableIdempotencyCheck: true,
      continueOnError: true,
      progressReportingInterval: 10,
      maxExecutionTimeMs: 3600000, // 1 hour
      maxIterations: 100, // Reduced from 1000 to prevent over-fetching
      maxConsecutiveEmptyBatches: 3, // Reduced from 10 to stop earlier
      memoryCheckInterval: 30000, // 30 seconds
      maxMemoryUsageMB: 1024, // 1GB
    },

    // Live configuration
    live: {
      reconnectAttempts: 10,
      reconnectDelayMs: 1000,
      maxReconnectDelayMs: 30000,
      heartbeatIntervalMs: 30000,
      subscriptionRetries: 3,
      subscriptionRetryDelayMs: 5000,
      enableAutoSubscription: true,
      subscribeToAllMarkets: env.ENABLE_MARKET_PROCESSING,
      subscribeToAllEvents: env.ENABLE_EVENT_PROCESSING,
      subscribeToPriceUpdates: true,
      subscribeToTrades: true,
      subscribeToOrderBook: false,
      enableSubscriptionPersistence: true,
      messageProcessingTimeoutMs: 10000,
      queuePriority: 5,
      batchSize: 50,
      batchFlushIntervalMs: 1000,
      enableBatching: true,
    },

    // Schedule configuration
    schedule: {
      bootstrapInterval: 24, // 24 hours
      bootstrapHour: 2, // 2 AM UTC
      liveRestartInterval: 12, // 12 hours
      healthCheckInterval: 5, // 5 minutes
    },

    // Recovery configuration
    recovery: {
      maxRetries: 5,
      retryDelayMs: 30000,
      circuitBreakerThreshold: 10,
      circuitBreakerTimeoutMs: 300000, // 5 minutes
    },

    // Monitoring configuration
    monitoring: {
      enableMetrics: env.ENABLE_METRICS,
      enableAlerts: true,
      alertThresholds: {
        errorRate: 5.0, // 5%
        queueDepth: 1000,
        processingDelay: 10, // 10 minutes
      },
    },
  };

  const controller = createIngestionController(controllerConfig);

  // Set up event handlers
  setupControllerEventHandlers(controller);

  // Make controller available to dashboard
  setIngestionController(controller);

  return controller;
}

/**
 * Sets up event handlers for the ingestion controller
 */
function setupControllerEventHandlers(controller: IngestionController): void {
  // Mode events
  controller.on('starting', (data) => {
    logger.info('Ingestion starting', { context: data });
  });

  controller.on('started', (data) => {
    logger.info('Ingestion started successfully', { context: data });
  });

  controller.on('stopped', (data) => {
    logger.info('Ingestion stopped', { context: data });
  });

  controller.on('failed', (data) => {
    logger.error('Ingestion failed', new IngestionError(data.error, 'INGESTION_FAILED'), {
      context: data,
    });
  });

  // Mode switching events
  controller.on('mode-switching', (data) => {
    logger.info('Switching ingestion mode', { context: data });
  });

  controller.on('mode-switched', (data) => {
    logger.info('Ingestion mode switched', { context: data });
  });

  controller.on('mode-switch-failed', (data) => {
    logger.error('Mode switch failed', new IngestionError(data.error, 'MODE_SWITCH_FAILED'), {
      context: data,
    });
  });

  // Bootstrap events
  controller.on('bootstrap-progress', (data) => {
    logger.info('Bootstrap progress', {
      context: {
        phase: data.phase,
        processed: data.processed,
        batch: data.batch,
        errors: data.errors,
      },
    });
  });

  controller.on('bootstrap-completed', (data) => {
    logger.info('Bootstrap completed', { context: { stats: data.stats } });
  });

  controller.on('bootstrap-failed', (data) => {
    logger.error('Bootstrap failed', new IngestionError(data.error, 'BOOTSTRAP_FAILED'), {
      context: data,
    });
  });

  // Live mode events
  controller.on('live-connected', (data) => {
    logger.info('Live mode connected', { context: data });
  });

  controller.on('live-disconnected', (data) => {
    logger.warn('Live mode disconnected', { context: data });
  });

  controller.on('live-stats-updated', (stats) => {
    if (process.env.LOG_LEVEL === 'debug') {
      logger.debug('Live stats updated', {
        context: {
          connectedTime: stats.connectedTime,
          messagesReceived: stats.messagesReceived,
          messagesProcessed: stats.messagesProcessed,
          errors: stats.errors,
        },
      });
    }
  });

  // Market data events
  controller.on('price-update', (data) => {
    if (process.env.LOG_LEVEL === 'debug') {
      logger.debug('Price update received', {
        context: {
          tokenId: data.data.tokenId,
          price: data.data.price,
        },
      });
    }
  });

  controller.on('trade-update', (data) => {
    if (process.env.LOG_LEVEL === 'debug') {
      logger.debug('Trade update received', {
        context: {
          marketId: data.data.marketId,
          price: data.data.price,
          size: data.data.size,
        },
      });
    }
  });

  controller.on('resolution-update', (data) => {
    logger.info('Resolution update received', {
      context: {
        marketId: data.data.marketId,
        eventId: data.data.eventId,
        outcome: data.data.outcome,
      },
    });
  });

  // Health and error events
  controller.on('health-checked', (health) => {
    if (!health.healthy) {
      logger.warn('Health check issues detected', {
        context: {
          issues: health.issues,
          recommendations: health.recommendations,
        },
      });
    }
  });

  controller.on('health-check-failed', (error) => {
    logger.error('Health check failed', error instanceof Error ? error : new Error(String(error)));
  });

  controller.on('circuit-breaker-tripped', (data) => {
    logger.warn('Circuit breaker tripped', {
      context: {
        consecutiveErrors: data.consecutiveErrors,
        timeout: data.timeout,
      },
    });
  });

  controller.on('circuit-breaker-reset', () => {
    logger.info('Circuit breaker reset');
  });

  // Mode errors
  controller.on('mode-error', (data) => {
    logger.error(`Mode error in ${data.mode}`, new IngestionError(data.error, 'MODE_ERROR'), {
      context: {
        mode: data.mode,
        consecutiveErrors: data.consecutiveErrors,
      },
    });
  });
}

/**
 * Starts the application with comprehensive error handling
 */
async function startApplication(): Promise<void> {
  try {
    logger.info('🚀 Starting SignalCast Prediction Market Ingestion System');

    // Validate application configuration
    await errorBoundary.wrapAsync(
      async () => {
        await validateApplication();
      },
      {
        name: 'application-validation',
        component: 'main-application',
        category: ErrorCategory.SYSTEM,
        severity: ErrorSeverity.CRITICAL,
        retryable: false,
        context: { phase: 'validation' },
      }
    );

    // Determine ingestion mode
    const mode = determineIngestionMode();
    logger.info(`Starting in ${mode} mode`);

    // Create and configure ingestion controller
    ingestionController = await errorBoundary.wrapAsync(
      async () => {
        return await createAndConfigureController(mode);
      },
      {
        name: 'controller-creation',
        component: 'main-application',
        category: ErrorCategory.SYSTEM,
        severity: ErrorSeverity.CRITICAL,
        retryable: false,
        context: { mode },
      }
    );

    // Start web server
    webServer = await errorBoundary.wrapAsync(
      async () => {
        return await startServer();
      },
      {
        name: 'web-server-start',
        component: 'main-application',
        category: ErrorCategory.SYSTEM,
        severity: ErrorSeverity.CRITICAL,
        retryable: false,
        context: { port: getEnv().PORT },
      }
    );

    // Start ingestion
    await errorBoundary.wrapAsync(
      async () => {
        await ingestionController!.start();
      },
      {
        name: 'controller-start',
        component: 'main-application',
        category: ErrorCategory.SYSTEM,
        severity: ErrorSeverity.CRITICAL,
        retryable: true,
        maxRetries: 2,
        context: { mode },
      }
    );

    // Start health monitoring
    startHealthMonitoring();

    // Log error handling status
    const errorStatus = getErrorHandlingStatus();
    logger.info('🛡️ Error handling initialized', {
      context: {
        globalErrors: errorStatus.globalHandler.errorHistorySize,
        recoveryStrategies: errorStatus.globalHandler.recoveryStrategies,
        systemHealth: errorStatus.systemHealth.status,
      },
    });

    logger.info('✅ SignalCast Ingestion System started successfully');
    logger.info(`📊 Mode: ${mode}`);
    logger.info('🛡️ Error boundaries active');
    logger.info('🌐 Dashboard available at http://159.203.138.174:3000');
    logger.info('🔗 Use Ctrl+C to stop gracefully');

  } catch (error) {
    logger.error('Failed to start application', error instanceof Error ? error : new Error(String(error)));
    process.exit(1);
  }
}

// =============================================================================
// Health Monitoring
// =============================================================================

/**
 * Starts periodic health monitoring
 */
function startHealthMonitoring(): void {
  setInterval(async () => {
    if (isShuttingDown || !ingestionController) {
      return;
    }

    try {
      // const health = await ingestionController.performHealthCheck(); // TODO: Make this method public

      // TODO: Re-enable when health check is public
      /*
      // Log health status at info level if there are issues
      if (!health.healthy) {
        logger.warn('Health check detected issues', {
          context: {
            issues: health.issues,
            recommendations: health.recommendations,
            queueDepths: health.metrics.queueDepths,
            errorRate: health.metrics.errorRate,
          },
        });
      }
      */
    } catch (error) {
      logger.error('Health monitoring failed', error instanceof Error ? error : new Error(String(error)));
    }
  }, HEALTH_CHECK_INTERVAL);
}

// =============================================================================
// Graceful Shutdown
// =============================================================================

/**
 * Performs graceful shutdown of the application
 */
async function performGracefulShutdown(): Promise<void> {
  logger.info('Initiating graceful shutdown');

  const shutdownStart = Date.now();

  try {
    // Stop web server
    if (webServer) {
      logger.info('Stopping web server');
      webServer.close(() => {
        logger.info('Web server stopped');
      });
    }

    // Stop ingestion controller
    if (ingestionController) {
      logger.info('Stopping ingestion controller');

      try {
        await Promise.race([
          ingestionController.stop(),
          sleep(SHUTDOWN_TIMEOUT),
        ]);
        logger.info('Ingestion controller stopped successfully');
      } catch (error) {
        logger.error('Failed to stop ingestion controller gracefully', error instanceof Error ? error : new Error(String(error)));
      }
    }

    const shutdownDuration = Date.now() - shutdownStart;
    logger.info(`Graceful shutdown completed in ${shutdownDuration}ms`);

  } catch (error) {
    logger.error('Error during graceful shutdown', error instanceof Error ? error : new Error(String(error)));
    throw error;
  }
}

// =============================================================================
// Application Entry Point
// =============================================================================

/**
 * Main application entry point
 */
async function main(): Promise<void> {
  try {
    // Setup signal handlers first
    setupSignalHandlers();

    // Start the application
    await startApplication();

    // Keep the process alive
    // The application will continue running until shutdown signals are received

  } catch (error) {
    logger.error('Application startup failed', error instanceof Error ? error : new Error(String(error)));
    process.exit(1);
  }
}

// =============================================================================
// Handle CLI Arguments and Help
// =============================================================================

/**
 * Shows usage help
 */
function showHelp(): void {
  console.log(`
SignalCast Prediction Market Ingestion System

USAGE:
  npm start [MODE] [OPTIONS]

MODES:
  --bootstrap, -b    Run bootstrap mode (fetch all historical data)
  --live, -l         Run live mode (real-time WebSocket updates)
  --hybrid, -h       Run hybrid mode (bootstrap + live) [default for production]
  --disabled, -d     Run with ingestion disabled

OPTIONS:
  --help, -h         Show this help message

ENVIRONMENT VARIABLES:
  NODE_ENV           Environment (development|production|test)
  REDIS_HOST         Redis server host
  REDIS_PORT         Redis server port
  POLYMARKET_BASE_URL Polymarket API base URL
  LOG_LEVEL          Logging level (trace|debug|info|warn|error|fatal)

EXAMPLES:
  npm start                    # Start in default mode
  npm start --bootstrap        # Start in bootstrap mode
  npm start --live             # Start in live mode
  npm start --hybrid           # Start in hybrid mode

For more information, see the documentation.
`);
}

// Check for help flag
if (process.argv.includes('--help') || process.argv.includes('-h')) {
  showHelp();
  process.exit(0);
}

// Start the application
main().catch((error) => {
  console.error('Fatal error:', error);
  process.exit(1);
});
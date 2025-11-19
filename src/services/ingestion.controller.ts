/**
 * Main ingestion controller coordinating both bootstrap and live modes
 * Provides centralized orchestration, state management, and monitoring
 * Handles mode transitions, scheduling, and comprehensive error recovery
 */

import { EventEmitter } from 'events';
import { BootstrapMode, createBootstrapMode, BootstrapConfig, BootstrapStats } from '../modes/bootstrap';
import { LiveMode, createLiveMode, LiveConfig, LiveStats } from '../modes/live';
import { EventsQueue, createEventsQueue } from '../queues/events.queue';
import { MarketsQueue, createMarketsQueue } from '../queues/markets.queue';
import { EventsWorker, createEventsWorker } from '../workers/events.worker';
import { MarketsWorker, createMarketsWorker } from '../workers/markets.worker';
import { queueManager } from '../config/bullmq';
import { Redis } from 'ioredis';
import { getRedisConnection } from '../redis/connection';
import { createRedisHelper, RedisHelper } from '../utils/redis-helper';
import { logger, createComponentLogger } from '../utils/logger';
import { sleep } from '../utils/sleep';
import { retry } from '../utils/retry';
import { IngestionError } from '../types';
import { getAtomicStateManager, StateUpdateResult } from './atomic-state-manager';
import { getErrorBoundary, safeSetInterval, safeSetTimeout, ErrorCategory, ErrorSeverity } from '../utils/error-boundaries';
import { getGlobalErrorHandler } from '../utils/global-error-handler';

// =============================================================================
// Types and Interfaces
// =============================================================================

export type IngestionMode = 'bootstrap' | 'live' | 'hybrid' | 'disabled';

export interface IngestionControllerConfig {
  mode: IngestionMode;
  bootstrap?: BootstrapConfig;
  live?: LiveConfig;
  schedule?: {
    bootstrapInterval?: number; // Hours between bootstrap runs
    bootstrapHour?: number; // Hour of day to run bootstrap (0-23)
    liveRestartInterval?: number; // Hours between live mode restarts
    healthCheckInterval?: number; // Minutes between health checks
  };
  recovery?: {
    maxRetries: number;
    retryDelayMs: number;
    circuitBreakerThreshold: number;
    circuitBreakerTimeoutMs: number;
  };
  monitoring?: {
    enableMetrics: boolean;
    enableAlerts: boolean;
    alertThresholds: {
      errorRate: number; // Percentage
      queueDepth: number;
      processingDelay: number; // Minutes
    };
  };
}

export interface IngestionState {
  mode: IngestionMode;
  isRunning: boolean;
  startedAt?: Date;
  bootstrap?: {
    isRunning: boolean;
    lastRunAt?: Date;
    lastSuccessfulRunAt?: Date;
    stats?: BootstrapStats;
  };
  live?: {
    isRunning: boolean;
    isConnected: boolean;
    sessionId?: string;
    connectedAt?: Date;
    stats?: LiveStats;
  };
  lastHealthCheck?: Date;
  errors: string[];
  restartCount: number;
}

export interface IngestionHealth {
  healthy: boolean;
  issues: string[];
  recommendations: string[];
  components: {
    controller: boolean;
    bootstrap: boolean;
    live: boolean;
    queues: boolean;
    redis: boolean;
  };
  metrics: {
    uptime: number;
    errorRate: number;
    queueDepths: {
      events: number;
      markets: number;
    };
    processingDelays: {
      events: number;
      markets: number;
    };
  };
}

export interface IngestionSchedule {
  nextBootstrapRun?: Date;
  nextLiveRestart?: Date;
  nextHealthCheck?: Date;
}

// =============================================================================
// Redis Keys for Controller State Management
// =============================================================================

const REDIS_KEYS = {
  CONTROLLER_STATE: 'ingestion:controller:state',
  CONTROLLER_HEALTH: 'ingestion:controller:health',
  CONTROLLER_SCHEDULE: 'ingestion:controller:schedule',
  LAST_MODE_SWITCH: 'ingestion:controller:last_mode_switch',
  ERROR_LOG: 'ingestion:controller:error_log',
  METRICS: 'ingestion:controller:metrics',
} as const;

// =============================================================================
// Ingestion Controller Implementation
// =============================================================================

export class IngestionController extends EventEmitter {
  private config: IngestionControllerConfig;
  private bootstrapMode: BootstrapMode | null = null;
  private liveMode: LiveMode | null = null;
  private eventsQueue: EventsQueue;
  private marketsQueue: MarketsQueue;
  private eventsWorker: EventsWorker | null = null;
  private marketsWorker: MarketsWorker | null = null;
  private redis: Redis;
  private redisHelper: RedisHelper;
  private logger = createComponentLogger('ingestion-controller');
  private atomicStateManager = getAtomicStateManager();
  private errorBoundary = getErrorBoundary();
  private globalErrorHandler = getGlobalErrorHandler();

  // State management
  private isRunning = false;
  private shouldStop = false;
  private currentMode: IngestionMode = 'disabled';
  private state: IngestionState;
  private stateKey = REDIS_KEYS.CONTROLLER_STATE;

  // Timers and scheduling
  private healthCheckTimer: NodeJS.Timeout | null = null;
  private scheduleTimer: NodeJS.Timeout | null = null;
  private modeSwitchTimer: NodeJS.Timeout | null = null;

  // Circuit breaker state
  private consecutiveErrors = 0;
  private circuitBreakerOpen = false;
  private circuitBreakerOpenAt: number | null = null;

  constructor(config?: Partial<IngestionControllerConfig>) {
    super();

    this.config = {
      mode: 'disabled',
      schedule: {
        bootstrapInterval: 24, // 24 hours
        bootstrapHour: 2, // 2 AM
        liveRestartInterval: 12, // 12 hours
        healthCheckInterval: 5, // 5 minutes
      },
      recovery: {
        maxRetries: 5,
        retryDelayMs: 30000,
        circuitBreakerThreshold: 10,
        circuitBreakerTimeoutMs: 300000, // 5 minutes
      },
      monitoring: {
        enableMetrics: true,
        enableAlerts: true,
        alertThresholds: {
          errorRate: 5.0, // 5%
          queueDepth: 1000,
          processingDelay: 10, // 10 minutes
        },
      },
      ...config,
    };

    this.eventsQueue = createEventsQueue(queueManager);
    this.marketsQueue = createMarketsQueue(queueManager);
    this.redis = getRedisConnection() as any;
    this.redisHelper = createRedisHelper(this.redis);

    this.state = {
      mode: this.config.mode,
      isRunning: false,
      errors: [],
      restartCount: 0,
    };

    this.logger.info('Ingestion controller initialized', {
      context: {
        config: this.config,
      },
    });
  }

  /**
   * Starts the ingestion controller
   */
  async start(): Promise<void> {
    if (this.isRunning) {
      throw new IngestionError('Ingestion controller is already running', 'CONTROLLER_ALREADY_RUNNING');
    }

    this.isRunning = true;
    this.shouldStop = false;

    this.logger.info('Starting ingestion controller', {
      context: {
        mode: this.config.mode,
      },
    });

    this.emit('starting', { mode: this.config.mode });

    try {
      // Initialize queues first to ensure they're registered before any operations
      this.logger.info('Initializing queues');
      try {
        await Promise.all([
          this.eventsQueue.initialize(),
          this.marketsQueue.initialize(),
        ]);
        this.logger.info('Queue initialization completed successfully');
      } catch (queueError) {
        this.logger.error('Queue initialization failed - Redis connection issue?', queueError instanceof Error ? queueError : new Error(String(queueError)));
        throw new IngestionError('Failed to initialize queues - check Redis connection', 'QUEUE_INITIALIZATION_FAILED');
      }

      // Initialize workers
      this.logger.info('Initializing workers');
      try {
        await this.startWorkers();
        this.logger.info('Worker initialization completed successfully');
      } catch (workerError) {
        this.logger.error('Worker initialization failed', workerError instanceof Error ? workerError : new Error(String(workerError)));
        throw new IngestionError('Failed to initialize workers', 'WORKER_INITIALIZATION_FAILED');
      }

      // Initialize state
      await this.updateState({
        isRunning: true,
        startedAt: new Date(),
        mode: this.config.mode,
      });

      // Start the specified mode
      await this.switchMode(this.config.mode);

      // Start background tasks
      this.startBackgroundTasks();

      this.logger.info('Ingestion controller started successfully', {
        context: {
          mode: this.currentMode,
        },
      });

      this.emit('started', { mode: this.currentMode });

    } catch (error) {
      this.logger.error('Failed to start ingestion controller', error instanceof Error ? error : new Error(String(error)));

      this.emit('failed', {
        mode: this.config.mode,
        error: error instanceof Error ? error.message : String(error),
      });

      await this.stop();
      throw error;
    }
  }

  /**
   * Stops the ingestion controller
   */
  async stop(): Promise<void> {
    if (!this.isRunning) {
      return;
    }

    this.logger.info('Stopping ingestion controller');

    this.shouldStop = true;

    // Clear timers
    this.clearTimers();

    // Stop workers
    await this.stopWorkers();

    // Stop active modes
    await this.stopActiveModes();

    // Update state
    await this.updateState({
      isRunning: false,
      mode: 'disabled',
    });

    this.isRunning = false;

    this.logger.info('Ingestion controller stopped');
    this.emit('stopped');
  }

  /**
   * Switches to a different ingestion mode
   */
  async switchMode(newMode: IngestionMode): Promise<void> {
    if (this.currentMode === newMode) {
      this.logger.debug(`Already in mode: ${newMode}`);
      return;
    }

    this.logger.info(`Switching from mode ${this.currentMode} to ${newMode}`);

    this.emit('mode-switching', { from: this.currentMode, to: newMode });

    try {
      // Stop current modes
      await this.stopActiveModes();

      // Start new mode
      switch (newMode) {
        case 'bootstrap':
          await this.startBootstrapMode();
          break;
        case 'live':
          await this.startLiveMode();
          break;
        case 'hybrid':
          await this.startHybridMode();
          break;
        case 'disabled':
          // Nothing to start
          break;
        default:
          throw new IngestionError(`Unknown mode: ${newMode}`, 'UNKNOWN_MODE');
      }

      this.currentMode = newMode;
      await this.updateState({ mode: newMode });
      await this.recordModeSwitch(newMode);

      this.logger.info(`Successfully switched to mode: ${newMode}`);
      this.emit('mode-switched', { from: this.currentMode, to: newMode });

    } catch (error) {
      this.logger.error(`Failed to switch to mode ${newMode}`, error instanceof Error ? error : new Error(String(error)));
      this.emit('mode-switch-failed', { mode: newMode, error });

      // Try to recover by going to a safe state
      await this.switchMode('disabled');
      throw error;
    }
  }

  /**
   * Starts bootstrap mode
   */
  private async startBootstrapMode(): Promise<void> {
    if (!this.bootstrapMode) {
      this.bootstrapMode = createBootstrapMode(
        this.config.bootstrap,
        this.eventsQueue,
        this.marketsQueue
      );
      this.setupBootstrapEventHandlers();
    }

    // Run bootstrap and handle completion
    const stats = await this.bootstrapMode.start();

    await this.updateState({
      bootstrap: {
        isRunning: false,
        lastRunAt: new Date(),
        lastSuccessfulRunAt: new Date(),
        stats,
      },
    });

    this.logger.info('Bootstrap mode completed', {
      context: { stats },
    });
  }

  /**
   * Starts live mode
   */
  private async startLiveMode(): Promise<void> {
    if (!this.liveMode) {
      this.liveMode = createLiveMode(
        this.config.live,
        this.eventsQueue,
        this.marketsQueue
      );
      this.setupLiveEventHandlers();
    }

    await this.liveMode.start();

    await this.updateState({
      live: {
        isRunning: true,
        isConnected: this.liveMode.isWebSocketConnected(),
        sessionId: this.liveMode.getCurrentSessionId(),
        connectedAt: new Date(),
      },
    });

    this.logger.info('Live mode started');
  }

  /**
   * Starts hybrid mode (bootstrap followed by live)
   */
  private async startHybridMode(): Promise<void> {
    this.logger.info('Starting hybrid mode');

    // First run bootstrap to get up to date
    await this.startBootstrapMode();

    // Then switch to live mode for real-time updates
    await this.startLiveMode();

    this.logger.info('Hybrid mode started successfully');
  }

  /**
   * Stops all active modes with sequential shutdown and timeout handling
   * Fixed to prevent deadlock by using sequential shutdown instead of Promise.all
   */
  private async stopActiveModes(): Promise<void> {
    const shutdownTasks: Array<{ name: string; task: () => Promise<void>; timeout: number }> = [];
    const shutdownResults: Array<{ name: string; success: boolean; error?: string }> = [];

    // Prepare shutdown tasks with timeouts
    if (this.bootstrapMode && this.bootstrapMode.isCurrentlyRunning()) {
      shutdownTasks.push({
        name: 'bootstrap-mode',
        task: async () => {
          await this.bootstrapMode!.stop();
          await this.updateState({
            bootstrap: {
              isRunning: false,
            },
          });
        },
        timeout: 30000, // 30 second timeout for bootstrap
      });
    }

    if (this.liveMode && this.liveMode.isCurrentlyRunning()) {
      shutdownTasks.push({
        name: 'live-mode',
        task: async () => {
          await this.liveMode!.stop();
          await this.updateState({
            live: {
              isRunning: false,
              isConnected: false,
            },
          });
        },
        timeout: 15000, // 15 second timeout for live mode
      });
    }

    // Execute shutdown tasks sequentially to prevent deadlock
    for (const shutdownTask of shutdownTasks) {
      try {
        this.logger.info(`Shutting down ${shutdownTask.name}...`);

        // Create timeout promise
        const timeoutPromise = new Promise<void>((_, reject) => {
          setTimeout(() => {
            reject(new Error(`Shutdown timeout: ${shutdownTask.name} did not complete within ${shutdownTask.timeout}ms`));
          }, shutdownTask.timeout);
        });

        // Race between shutdown task and timeout
        await Promise.race([shutdownTask.task(), timeoutPromise]);

        shutdownResults.push({ name: shutdownTask.name, success: true });
        this.logger.info(`Successfully shut down ${shutdownTask.name}`);

      } catch (error) {
        const errorMessage = error instanceof Error ? error.message : String(error);
        shutdownResults.push({ name: shutdownTask.name, success: false, error: errorMessage });
        this.logger.error(`Failed to shut down ${shutdownTask.name}`, new Error(errorMessage));

        // Continue with other shutdown tasks even if one fails
      }
    }

    // Log shutdown summary
    const successfulShutdowns = shutdownResults.filter(r => r.success).length;
    const totalShutdowns = shutdownResults.length;

    this.logger.info(`Shutdown completed: ${successfulShutdowns}/${totalShutdowns} components stopped gracefully`, {
      context: {
        results: shutdownResults,
      },
    });

    // If no components could be stopped, this is a critical issue
    if (totalShutdowns > 0 && successfulShutdowns === 0) {
      throw new Error('Critical: Failed to stop any active modes during shutdown');
    }
  }

  /**
   * Sets up event handlers for bootstrap mode
   */
  private setupBootstrapEventHandlers(): void {
    if (!this.bootstrapMode) return;

    this.bootstrapMode.on('progress', (progress) => {
      this.emit('bootstrap-progress', progress);
    });

    this.bootstrapMode.on('completed', (data) => {
      this.resetCircuitBreaker();
      this.emit('bootstrap-completed', data);
    });

    this.bootstrapMode.on('failed', (data) => {
      this.handleModeError('bootstrap', data.error);
      this.emit('bootstrap-failed', data);
    });
  }

  /**
   * Sets up event handlers for live mode
   */
  private setupLiveEventHandlers(): void {
    if (!this.liveMode) return;

    this.liveMode.on('websocket-connected', (data) => {
      this.resetCircuitBreaker();
      this.updateState({
        live: {
          isRunning: true,
          isConnected: true,
          connectedAt: new Date(),
        },
      });
      this.emit('live-connected', data);
    });

    this.liveMode.on('websocket-disconnected', (data) => {
      this.updateState({
        live: {
          isRunning: false,
          isConnected: false,
        },
      });
      this.emit('live-disconnected', data);
    });

    this.liveMode.on('stats-updated', (stats) => {
      this.updateState({
        live: {
          isRunning: true,
          isConnected: this.liveMode?.isWebSocketConnected() || false,
          stats,
        },
      });
      this.emit('live-stats-updated', stats);
    });

    this.liveMode.on('price-update', (data) => {
      this.emit('price-update', data);
    });

    this.liveMode.on('trade-update', (data) => {
      this.emit('trade-update', data);
    });

    this.liveMode.on('resolution-update', (data) => {
      this.emit('resolution-update', data);
    });
  }

  /**
   * Starts background tasks (health checks, scheduling) with error boundaries
   */
  private startBackgroundTasks(): void {
    // Health check timer - wrapped with error boundary
    if (this.config.schedule?.healthCheckInterval) {
      this.healthCheckTimer = safeSetInterval(
        async () => {
          await this.performHealthCheck();
        },
        this.config.schedule.healthCheckInterval * 60 * 1000, // Convert minutes to milliseconds
        {
          name: 'health-check-interval',
          component: 'ingestion-controller',
          category: ErrorCategory.SYSTEM,
          severity: ErrorSeverity.LOW,
          retryable: true as any,
          maxRetries: 1,
          context: { interval: this.config.schedule.healthCheckInterval },
        } as any
      );
    }

    // Schedule timer - wrapped with error boundary
    this.scheduleTimer = safeSetInterval(
      async () => {
        await this.checkSchedule();
      },
      60000, // Check every minute
      {
        name: 'schedule-check-interval',
        component: 'ingestion-controller',
        category: ErrorCategory.SYSTEM,
        severity: ErrorSeverity.MEDIUM,
        retryable: true as any,
        maxRetries: 2,
        context: { interval: 60000 },
      } as any
    );
  }

  /**
   * Clears all timers
   */
  private clearTimers(): void {
    if (this.healthCheckTimer) {
      clearInterval(this.healthCheckTimer);
      this.healthCheckTimer = null;
    }

    if (this.scheduleTimer) {
      clearInterval(this.scheduleTimer);
      this.scheduleTimer = null;
    }

    if (this.modeSwitchTimer) {
      clearTimeout(this.modeSwitchTimer);
      this.modeSwitchTimer = null;
    }
  }

  /**
   * Performs a comprehensive health check
   */
  private async performHealthCheck(): Promise<IngestionHealth> {
    const health: IngestionHealth = {
      healthy: true,
      issues: [],
      recommendations: [],
      components: {
        controller: true,
        bootstrap: true,
        live: true,
        queues: true,
        redis: true,
      },
      metrics: {
        uptime: this.state.startedAt ? Date.now() - (this.state.startedAt instanceof Date ? this.state.startedAt.getTime() : new Date(this.state.startedAt).getTime()) : 0,
        errorRate: this.calculateErrorRate(),
        queueDepths: {
          events: 0,
          markets: 0,
        },
        processingDelays: {
          events: 0,
          markets: 0,
        },
      },
    };

    try {
      // Check queue health
      const [eventsStats, marketsStats] = await Promise.all([
        this.eventsQueue.getQueueStats(),
        this.marketsQueue.getQueueStats(),
      ]);

      health.metrics.queueDepths.events = eventsStats.waiting + eventsStats.active;
      health.metrics.queueDepths.markets = marketsStats.waiting + marketsStats.active;

      // Check Redis connectivity
      await this.redisHelper.ping();

      // Check mode-specific health
      if (this.bootstrapMode && this.bootstrapMode.isCurrentlyRunning()) {
        const bootstrapStats = await this.bootstrapMode.getStats();
        health.components.bootstrap = !bootstrapStats.state.isRunning || bootstrapStats.progress !== null;
      }

      if (this.liveMode && this.liveMode.isCurrentlyRunning()) {
        health.components.live = this.liveMode.isWebSocketConnected();
      }

      // Check for issues
      if (health.metrics.errorRate > this.config.monitoring?.alertThresholds.errorRate) {
        health.healthy = false;
        health.issues.push(`High error rate: ${health.metrics.errorRate.toFixed(2)}%`);
        health.recommendations.push('Check logs for frequent errors and consider restarting');
      }

      if (health.metrics.queueDepths.events > this.config.monitoring?.alertThresholds.queueDepth) {
        health.issues.push(`High events queue depth: ${health.metrics.queueDepths.events}`);
        health.recommendations.push('Consider adding more event workers or optimizing processing');
      }

      if (health.metrics.queueDepths.markets > this.config.monitoring?.alertThresholds.queueDepth) {
        health.issues.push(`High markets queue depth: ${health.metrics.queueDepths.markets}`);
        health.recommendations.push('Consider adding more market workers or optimizing processing');
      }

      // Update state
      await this.updateState({ lastHealthCheck: new Date() });

      // Store health check results
      await this.redisHelper.set(REDIS_KEYS.CONTROLLER_HEALTH, JSON.stringify(health));

      this.emit('health-checked', health);

      return health;

    } catch (error) {
      health.healthy = false;
      health.issues.push(`Health check failed: ${error instanceof Error ? error.message : String(error)}`);

      this.logger.error('Health check failed', error instanceof Error ? error : new Error(String(error)));
      this.emit('health-check-failed', error);

      return health;
    }
  }

  /**
   * Checks and executes scheduled tasks
   */
  private async checkSchedule(): Promise<void> {
    const now = new Date();
    const schedule = await this.getSchedule();

    // Check if it's time for bootstrap run
    if (this.config.schedule?.bootstrapHour !== undefined &&
        now.getHours() === this.config.schedule.bootstrapHour &&
        now.getMinutes() === 0) {

      const lastRun = this.state.bootstrap?.lastRunAt;
      const shouldRun = !lastRun ||
        (now.getTime() - lastRun.getTime()) > (this.config.schedule.bootstrapInterval! * 60 * 60 * 1000);

      if (shouldRun && this.currentMode !== 'bootstrap') {
        this.logger.info('Starting scheduled bootstrap run');

        // Schedule mode switch to bootstrap, then back to current mode
        await this.switchMode('bootstrap');

        // Schedule switch back to original mode after bootstrap completes - wrapped with error boundary
        this.modeSwitchTimer = safeSetTimeout(
          async () => {
            await this.errorBoundary.wrapAsync(
              () => this.switchMode(this.config.mode),
              {
                name: 'switch-back-after-bootstrap',
                component: 'ingestion-controller',
                category: ErrorCategory.SYSTEM,
                severity: ErrorSeverity.HIGH,
                retryable: true as any,
                maxRetries: 2,
                context: { originalMode: this.config.mode },
              }
            );
          },
          60000, // Wait 1 minute for bootstrap to complete
          {
            name: 'mode-switch-timeout-callback',
            component: 'ingestion-controller',
            category: ErrorCategory.SYSTEM,
            severity: ErrorSeverity.HIGH,
            retryable: false as any,
            context: { delay: 60000 },
          } as any
        );
      }
    }

    // Check if it's time for live mode restart
    if (this.config.schedule?.liveRestartInterval && this.currentMode === 'live') {
      const lastRestart = this.state.live?.connectedAt;
      const shouldRestart = lastRestart &&
        (now.getTime() - lastRestart.getTime()) > (this.config.schedule.liveRestartInterval * 60 * 60 * 1000);

      if (shouldRestart) {
        this.logger.info('Restarting live mode for maintenance');

        if (this.liveMode) {
          await this.liveMode.stop();
          await this.liveMode.start();
        }
      }
    }
  }

  /**
   * Handles mode-specific errors
   */
  private async handleModeError(mode: 'bootstrap' | 'live', error: string): Promise<void> {
    this.consecutiveErrors++;
    this.state.errors.push(error);

    // Keep only last 100 errors
    if (this.state.errors.length > 100) {
      this.state.errors = this.state.errors.slice(-100);
    }

    await this.updateState({
      errors: this.state.errors,
    });

    this.logger.error(`${mode} mode error`, new IngestionError(error, `${mode.toUpperCase()}_ERROR`));

    // Check if we should trip the circuit breaker
    if (this.consecutiveErrors >= this.config.recovery?.circuitBreakerThreshold) {
      this.tripCircuitBreaker();
    }

    this.emit('mode-error', { mode, error, consecutiveErrors: this.consecutiveErrors });
  }

  /**
   * Trips the circuit breaker
   */
  private tripCircuitBreaker(): void {
    if (this.circuitBreakerOpen) return;

    this.circuitBreakerOpen = true;
    this.circuitBreakerOpenAt = Date.now();

    this.logger.warn('Circuit breaker tripped due to consecutive errors');

    this.emit('circuit-breaker-tripped', {
      consecutiveErrors: this.consecutiveErrors,
      timeout: this.config.recovery?.circuitBreakerTimeoutMs,
    });

    // Schedule circuit breaker reset - wrapped with error boundary
    safeSetTimeout(
      () => {
        this.resetCircuitBreaker();
      },
      this.config.recovery?.circuitBreakerTimeoutMs || 300000,
      {
        name: 'circuit-breaker-reset',
        component: 'ingestion-controller',
        category: ErrorCategory.SYSTEM,
        severity: ErrorSeverity.MEDIUM,
        retryable: false as any,
        context: { timeout: this.config.recovery?.circuitBreakerTimeoutMs },
      } as any
    );
  }

  /**
   * Resets the circuit breaker
   */
  private resetCircuitBreaker(): void {
    if (!this.circuitBreakerOpen) return;

    this.circuitBreakerOpen = false;
    this.consecutiveErrors = 0;
    this.circuitBreakerOpenAt = null;

    this.logger.info('Circuit breaker reset');
    this.emit('circuit-breaker-reset');
  }

  /**
   * Calculates error rate percentage
   */
  private calculateErrorRate(): number {
    // This is a simplified calculation - in production you'd want more sophisticated tracking
    const totalOperations = this.state.errors.length > 0 ? this.state.errors.length : 1;
    const totalErrors = this.state.errors.length;
    return (totalErrors / totalOperations) * 100;
  }

  /**
   * Updates the controller state atomically with optimistic locking
   */
  private async updateState(stateUpdate: Partial<IngestionState>): Promise<void> {
    try {
      const result = await this.atomicStateManager.updateState(
        this.stateKey,
        (currentState: IngestionState | null) => {
          // Merge current state with updates
          const mergedState = {
            ...(currentState || {
              mode: 'disabled' as IngestionMode,
              isRunning: false,
              errors: [],
              restartCount: 0,
            }),
            ...stateUpdate,
          };

          // Validate state consistency
          return this.validateStateUpdate(mergedState, stateUpdate);
        },
        {
          maxRetries: 10,
          retryDelayMs: 50,
          conflictResolution: 'retry',
          enableValidation: true,
        }
      );

      if (result.success && result.state) {
        // Update local cache to stay in sync
        this.state = result.state.data;
      } else {
        // Log detailed error information for debugging
        this.logger.error('Atomic state update failed', new Error(result.error || 'Unknown error'), {
          stateUpdate,
          conflictDetected: result.conflictDetected,
          retryRecommended: result.retryRecommended,
        });

        // For critical errors, we might want to throw
        if (result.conflictDetected && !result.retryRecommended) {
          throw new IngestionError(
            `State update conflict: ${result.error}`,
            'STATE_UPDATE_CONFLICT'
          );
        }
      }
    } catch (error) {
      this.logger.error('Failed to update controller state atomically', error instanceof Error ? error : new Error(String(error)));
      throw error;
    }
  }

  /**
   * Records a mode switch
   */
  private async recordModeSwitch(mode: IngestionMode): Promise<void> {
    try {
      await this.redisHelper.set(REDIS_KEYS.LAST_MODE_SWITCH, JSON.stringify({
        mode,
        timestamp: new Date().toISOString(),
      }));
    } catch (error) {
      this.logger.error('Failed to record mode switch', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Gets the current schedule
   */
  private async getSchedule(): Promise<IngestionSchedule> {
    try {
      const scheduleData = await this.redisHelper.get(REDIS_KEYS.CONTROLLER_SCHEDULE);
      return scheduleData ? JSON.parse(scheduleData) : {};
    } catch (error) {
      this.logger.error('Failed to get schedule', error instanceof Error ? error : new Error(String(error)));
      return {};
    }
  }

  /**
   * Gets the current state atomically
   */
  async getState(): Promise<IngestionState> {
    try {
      const versionedState = await this.atomicStateManager.getState<IngestionState>(this.stateKey);

      if (versionedState) {
        // Convert date strings back to Date objects with validation
        const state = { ...versionedState.data };
        if (state.startedAt) {
          const date = new Date(state.startedAt);
          state.startedAt = isNaN(date.getTime()) ? new Date() : date;
        }
        if (state.bootstrap?.lastRunAt) {
          const date = new Date(state.bootstrap.lastRunAt);
          state.bootstrap.lastRunAt = isNaN(date.getTime()) ? new Date() : date;
        }
        if (state.bootstrap?.lastSuccessfulRunAt) {
          const date = new Date(state.bootstrap.lastSuccessfulRunAt);
          state.bootstrap.lastSuccessfulRunAt = isNaN(date.getTime()) ? new Date() : date;
        }
        if (state.live?.connectedAt) {
          const date = new Date(state.live.connectedAt);
          state.live.connectedAt = isNaN(date.getTime()) ? new Date() : date;
        }
        if (state.lastHealthCheck) {
          const date = new Date(state.lastHealthCheck);
          state.lastHealthCheck = isNaN(date.getTime()) ? new Date() : date;
        }

        // Update local cache
        this.state = state;
        return state;
      }
    } catch (error) {
      this.logger.error('Failed to get state from Redis atomically', error instanceof Error ? error : new Error(String(error)));
    }
    return this.state;
  }

  /**
   * Validates state updates for consistency and business rules
   */
  private validateStateUpdate(
    mergedState: IngestionState,
    stateUpdate: Partial<IngestionState>
  ): IngestionState {
    // Validate mode transitions
    if (stateUpdate.mode && mergedState.isRunning && stateUpdate.mode !== mergedState.mode) {
      this.logger.warn('Mode change detected while running', {
        from: mergedState.mode,
        to: stateUpdate.mode,
      });
    }

    // Ensure error array doesn't grow too large
    if (mergedState.errors.length > 1000) {
      mergedState.errors = mergedState.errors.slice(-500); // Keep last 500 errors
      this.logger.warn('Trimmed error array to prevent memory issues', {
        originalCount: mergedState.errors.length + 500,
        newCount: mergedState.errors.length,
      });
    }

    // Validate restart count
    if (typeof mergedState.restartCount !== 'number' || mergedState.restartCount < 0) {
      mergedState.restartCount = 0;
      this.logger.warn('Invalid restart count detected, reset to 0');
    }

    // Validate nested state objects
    if (mergedState.bootstrap) {
      mergedState.bootstrap = this.validateBootstrapState(mergedState.bootstrap);
    }

    if (mergedState.live) {
      mergedState.live = this.validateLiveState(mergedState.live);
    }

    return mergedState;
  }

  /**
   * Validates bootstrap state consistency
   */
  private validateBootstrapState(bootstrap: any): any {
    return {
      isRunning: Boolean(bootstrap.isRunning),
      lastRunAt: bootstrap.lastRunAt ? new Date(bootstrap.lastRunAt) : undefined,
      lastSuccessfulRunAt: bootstrap.lastSuccessfulRunAt ? new Date(bootstrap.lastSuccessfulRunAt) : undefined,
      stats: bootstrap.stats || undefined,
    };
  }

  /**
   * Validates live state consistency
   */
  private validateLiveState(live: any): any {
    return {
      isRunning: Boolean(live.isRunning),
      isConnected: Boolean(live.isConnected),
      sessionId: typeof live.sessionId === 'string' ? live.sessionId : undefined,
      connectedAt: live.connectedAt ? new Date(live.connectedAt) : undefined,
      stats: live.stats || undefined,
    };
  }

  /**
   * Gets comprehensive controller statistics
   */
  async getStats(): Promise<{
    state: IngestionState;
    health?: IngestionHealth;
    schedule?: IngestionSchedule;
    modeStats: {
      bootstrap?: any;
      live?: any;
    };
    queueStats: {
      events: any;
      markets: any;
    };
  }> {
    const [state, health, schedule, queueStats] = await Promise.all([
      this.getState(),
      this.performHealthCheck(),
      this.getSchedule(),
      Promise.all([
        this.eventsQueue.getQueueStats(),
        this.marketsQueue.getQueueStats(),
      ]).then(([events, markets]) => ({ events, markets })),
    ]);

    const modeStats: any = {};

    if (this.bootstrapMode) {
      modeStats.bootstrap = await this.bootstrapMode.getStats();
    }

    if (this.liveMode) {
      modeStats.live = await this.liveMode.getStats();
    }

    return {
      state,
      health,
      schedule,
      modeStats,
      queueStats,
    };
  }

  /**
   * Triggers a manual bootstrap run
   */
  async triggerBootstrap(): Promise<BootstrapStats> {
    if (this.currentMode === 'bootstrap' && this.bootstrapMode?.isCurrentlyRunning()) {
      throw new IngestionError('Bootstrap is already running', 'BOOTSTRAP_ALREADY_RUNNING');
    }

    this.logger.info('Triggering manual bootstrap run');

    const originalMode = this.currentMode;
    await this.switchMode('bootstrap');

    const stats = await this.bootstrapMode!.start();

    await this.switchMode(originalMode);

    return stats;
  }

  /**
   * Gets the current mode
   */
  getCurrentMode(): IngestionMode {
    return this.currentMode;
  }

  /**
   * Checks if the controller is running
   */
  isCurrentlyRunning(): boolean {
    return this.isRunning;
  }

  /**
   * Checks if the circuit breaker is open
   */
  isCircuitBreakerOpen(): boolean {
    return this.circuitBreakerOpen;
  }

  /**
   * Cleanup method to close resources with sequential shutdown and timeout handling
   */
  async close(): Promise<void> {
    this.logger.info('Closing ingestion controller');

    try {
      // First stop the controller
      await this.stop();
    } catch (error) {
      this.logger.error('Error stopping controller during close', error instanceof Error ? error : new Error(String(error)));
      // Continue with cleanup even if stop fails
    }

    // Close modes sequentially with timeouts
    const closeOperations = [
      {
        name: 'bootstrap-mode',
        task: async () => {
          if (this.bootstrapMode) {
            await this.bootstrapMode.close();
            this.bootstrapMode = null;
          }
        },
        timeout: 10000,
      },
      {
        name: 'live-mode',
        task: async () => {
          if (this.liveMode) {
            await this.liveMode.close();
            this.liveMode = null;
          }
        },
        timeout: 10000,
      },
      {
        name: 'events-queue',
        task: async () => {
          await this.eventsQueue.close();
        },
        timeout: 5000,
      },
      {
        name: 'markets-queue',
        task: async () => {
          await this.marketsQueue.close();
        },
        timeout: 5000,
      },
    ];

    const closeResults: Array<{ name: string; success: boolean; error?: string }> = [];

    for (const operation of closeOperations) {
      try {
        this.logger.info(`Closing ${operation.name}...`);

        const timeoutPromise = new Promise<void>((_, reject) => {
          setTimeout(() => {
            reject(new Error(`Close timeout: ${operation.name} did not complete within ${operation.timeout}ms`));
          }, operation.timeout);
        });

        await Promise.race([operation.task(), timeoutPromise]);

        closeResults.push({ name: operation.name, success: true });
        this.logger.info(`Successfully closed ${operation.name}`);

      } catch (error) {
        const errorMessage = error instanceof Error ? error.message : String(error);
        closeResults.push({ name: operation.name, success: false, error: errorMessage });
        this.logger.error(`Failed to close ${operation.name}`, new Error(errorMessage));
      }
    }

    const successfulCloses = closeResults.filter(r => r.success).length;
    const totalCloses = closeResults.length;

    this.logger.info(`Controller close completed: ${successfulCloses}/${totalCloses} resources closed gracefully`, {
      context: {
        results: closeResults,
      },
    });

    this.emit('closed');
  }

  // =============================================================================
  // Worker Management Methods
  // =============================================================================

  /**
   * Starts all workers
   */
  private async startWorkers(): Promise<void> {
    this.logger.info('Starting workers...');

    // Start events worker
    this.eventsWorker = createEventsWorker();
    await this.eventsWorker.start();
    this.logger.info('Events worker started');

    // Start markets worker
    this.marketsWorker = createMarketsWorker();
    await this.marketsWorker.start();
    this.logger.info('Markets worker started');

    this.emit('workers-started', {
      eventsWorker: !!this.eventsWorker,
      marketsWorker: !!this.marketsWorker
    });
  }

  /**
   * Stops all workers
   */
  private async stopWorkers(): Promise<void> {
    this.logger.info('Stopping workers...');

    const stopPromises: Promise<void>[] = [];

    if (this.eventsWorker) {
      stopPromises.push(this.eventsWorker.stop().finally(() => {
        this.eventsWorker = null;
        this.logger.info('Events worker stopped');
      }));
    }

    if (this.marketsWorker) {
      stopPromises.push(this.marketsWorker.stop().finally(() => {
        this.marketsWorker = null;
        this.logger.info('Markets worker stopped');
      }));
    }

    await Promise.allSettled(stopPromises);

    this.emit('workers-stopped');
  }

  /**
   * Get worker status
   */
  public getWorkerStatus(): {
    eventsWorker: boolean;
    marketsWorker: boolean;
    totalWorkers: number;
  } {
    return {
      eventsWorker: !!this.eventsWorker,
      marketsWorker: !!this.marketsWorker,
      totalWorkers: (this.eventsWorker ? 1 : 0) + (this.marketsWorker ? 1 : 0)
    };
  }

  /**
   * Manually start events worker
   */
  public async startEventsWorker(): Promise<void> {
    if (this.eventsWorker) {
      this.logger.warn('Events worker is already running');
      return;
    }

    this.eventsWorker = createEventsWorker();
    await this.eventsWorker.start();
    this.logger.info('Events worker started manually');

    this.emit('worker-started', { type: 'events' });
  }

  /**
   * Manually stop events worker
   */
  public async stopEventsWorker(): Promise<void> {
    if (!this.eventsWorker) {
      this.logger.warn('Events worker is not running');
      return;
    }

    await this.eventsWorker.stop();
    this.eventsWorker = null;
    this.logger.info('Events worker stopped manually');

    this.emit('worker-stopped', { type: 'events' });
  }

  /**
   * Manually start markets worker
   */
  public async startMarketsWorker(): Promise<void> {
    if (this.marketsWorker) {
      this.logger.warn('Markets worker is already running');
      return;
    }

    this.marketsWorker = createMarketsWorker();
    await this.marketsWorker.start();
    this.logger.info('Markets worker started manually');

    this.emit('worker-started', { type: 'markets' });
  }

  /**
   * Manually stop markets worker
   */
  public async stopMarketsWorker(): Promise<void> {
    if (!this.marketsWorker) {
      this.logger.warn('Markets worker is not running');
      return;
    }

    await this.marketsWorker.stop();
    this.marketsWorker = null;
    this.logger.info('Markets worker stopped manually');

    this.emit('worker-stopped', { type: 'markets' });
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Creates a new ingestion controller instance
 */
export function createIngestionController(config?: Partial<IngestionControllerConfig>): IngestionController {
  return new IngestionController(config);
}

// =============================================================================
// Export
// =============================================================================

export default {
  IngestionController,
  createIngestionController,
};
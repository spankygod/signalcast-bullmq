/**
 * Global Error Handler for Comprehensive Error Management
 * Provides centralized error handling, monitoring, and recovery strategies
 * Works in conjunction with the Error Boundary system
 */

import { EventEmitter } from 'events';
import { logger, createComponentLogger } from './logger';
import { getErrorBoundary, ErrorSeverity, ErrorCategory } from './error-boundaries';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface GlobalErrorConfig {
  enableGracefulShutdown: boolean;
  shutdownTimeoutMs: number;
  maxErrorHistory: number;
  enableErrorDigest: boolean;
  errorDigestIntervalMs: number;
  enableHealthCheck: boolean;
  healthCheckIntervalMs: number;
  enableMetrics: boolean;
  metricsIntervalMs: number;
  enableRecovery: boolean;
  maxRecoveryAttempts: number;
  recoveryDelayMs: number;
}

export interface ErrorDigest {
  timestamp: Date;
  totalErrors: number;
  errorsByCategory: Record<string, number>;
  errorsBySeverity: Record<string, number>;
  topErrors: Array<{
    message: string;
    component: string;
    count: number;
    lastOccurrence: Date;
  }>;
  systemHealth: {
    memoryUsage: NodeJS.MemoryUsage;
    uptime: number;
    activeHandles: number;
    activeRequests: number;
  };
}

export interface SystemHealth {
  status: 'healthy' | 'degraded' | 'critical';
  score: number; // 0-100
  issues: string[];
  recommendations: string[];
  metrics: {
    memoryUsage: NodeJS.MemoryUsage;
    uptime: number;
    activeHandles: number;
    activeRequests: number;
    errorRate: number;
    consecutiveErrors: number;
    lastErrorTime?: Date;
  };
}

export interface RecoveryStrategy {
  name: string;
  condition: (error: Error, context: any) => boolean;
  action: (error: Error, context: any) => Promise<void>;
  priority: number;
}

// =============================================================================
// Global Error Handler Implementation
// =============================================================================

export class GlobalErrorHandler extends EventEmitter {
  private config: GlobalErrorConfig;
  private logger = createComponentLogger('global-error-handler');
  private errorHistory: Array<{ error: Error; timestamp: Date; context: any }> = [];
  private recoveryStrategies: RecoveryStrategy[] = [];
  private isShuttingDown = false;
  private digestTimer?: NodeJS.Timeout;
  private healthCheckTimer?: NodeJS.Timeout;
  private metricsTimer?: NodeJS.Timeout;
  private startTime = Date.now();
  private consecutiveErrors = 0;

  constructor(config?: Partial<GlobalErrorConfig>) {
    super();

    this.config = {
      enableGracefulShutdown: true,
      shutdownTimeoutMs: 5000,
      maxErrorHistory: 1000,
      enableErrorDigest: true,
      errorDigestIntervalMs: 300000, // 5 minutes
      enableHealthCheck: true,
      healthCheckIntervalMs: 60000, // 1 minute
      enableMetrics: true,
      metricsIntervalMs: 30000, // 30 seconds
      enableRecovery: true,
      maxRecoveryAttempts: 3,
      recoveryDelayMs: 5000,
      ...config,
    };

    this.setupHandlers();
    this.startBackgroundTasks();
    this.setupDefaultRecoveryStrategies();

    this.logger.info('Global error handler initialized', {
      context: { config: this.config },
    });
  }

  /**
   * Sets up global error handlers
   */
  private setupHandlers(): void {
    // Handle unhandled promise rejections
    process.on('unhandledRejection', (reason: Promise<any>, promise: Promise<any>) => {
      const error = reason instanceof Error ? reason : new Error(String(reason));

      this.handleError(error, {
        type: 'unhandled-rejection',
        promise: promise.toString(),
        stack: error.stack,
      });
    });

    // Handle uncaught exceptions
    process.on('uncaughtException', (error: Error) => {
      this.handleError(error, {
        type: 'uncaught-exception',
        stack: error.stack,
        fatal: true,
      });

      if (this.config.enableGracefulShutdown) {
        this.gracefulShutdown('uncaught-exception');
      } else {
        process.exit(1);
      }
    });

    // Handle warning events
    process.on('warning', (warning: Error) => {
      this.logger.warn('Process warning detected', {
        context: {
          name: warning.name,
          stack: warning.stack,
        },
      });
    });

    // Handle rejection handled events (Node.js 17+)
    process.on('rejectionHandled', (promise: Promise<any>) => {
      this.logger.debug('Promise rejection was handled', {
        context: { promise: promise.toString() },
      });
    });

    this.logger.info('Global error handlers installed');
  }

  /**
   * Handles errors with comprehensive logging and recovery
   */
  private handleError(error: Error, context: any): void {
    const timestamp = new Date();
    this.consecutiveErrors++;

    // Store error in history
    this.errorHistory.push({
      error,
      timestamp,
      context: { ...context, timestamp },
    });

    // Trim history if needed
    if (this.errorHistory.length > this.config.maxErrorHistory) {
      this.errorHistory = this.errorHistory.slice(-this.config.maxErrorHistory);
    }

    // Determine error severity and category
    const severity = this.classifyErrorSeverity(error, context);
    const category = this.classifyErrorCategory(error, context);

    // Log based on severity
    switch (severity) {
      case ErrorSeverity.CRITICAL:
        this.logger.error('Critical error occurred', error, { context });
        break;
      case ErrorSeverity.HIGH:
        this.logger.error('High severity error occurred', error, { context });
        break;
      case ErrorSeverity.MEDIUM:
        (this.logger.warn as any)('Medium severity error occurred', error instanceof Error ? error : new Error(String(error)), { context });
        break;
      case ErrorSeverity.LOW:
        (this.logger.debug as any)('Low severity error occurred', error instanceof Error ? error : new Error(String(error)), { context });
        break;
    }

    // Emit error event
    this.emit('error', {
      error,
      timestamp,
      context,
      severity,
      category,
      consecutiveErrors: this.consecutiveErrors,
    });

    // Attempt recovery if enabled
    if (this.config.enableRecovery && !context.fatal) {
      this.attemptRecovery(error, context);
    }

    // Check if we need to shutdown
    if (context.fatal || this.shouldEmergencyShutdown(error, context)) {
      this.logger.error('Initiating emergency shutdown', error, { context });
      this.gracefulShutdown('emergency-shutdown');
    }
  }

  /**
   * Classifies error severity
   */
  private classifyErrorSeverity(error: Error, context: any): ErrorSeverity {
    // Check for fatal context
    if (context.fatal) return ErrorSeverity.CRITICAL;

    // Check error types
    if (error.name === 'UncaughtExceptionError' || error.name === 'FatalError') {
      return ErrorSeverity.CRITICAL;
    }

    // Check for system-level errors
    if (error.message.includes('EMFILE') || error.message.includes('ENFILE') ||
        error.message.includes('ENOMEM') || error.message.includes('EACCES')) {
      return ErrorSeverity.CRITICAL;
    }

    // Check for network/database errors
    if (error.message.includes('ECONNREFUSED') || error.message.includes('ETIMEDOUT') ||
        error.message.includes('ENOTFOUND') || error.message.includes('ECONNRESET')) {
      return ErrorSeverity.HIGH;
    }

    // Check for business logic errors
    if (error.message.includes('validation') || error.message.includes('invalid') ||
        error.message.includes('not found') || error.message.includes('unauthorized')) {
      return ErrorSeverity.MEDIUM;
    }

    // Default to medium severity
    return ErrorSeverity.MEDIUM;
  }

  /**
   * Classifies error category
   */
  private classifyErrorCategory(error: Error, context: any): ErrorCategory {
    if (context.type === 'unhandled-exception' || context.type === 'uncaught-exception') {
      return ErrorCategory.SYSTEM;
    }

    if (error.message.includes('ECONN') || error.message.includes('ETIMEDOUT') ||
        error.message.includes('network') || error.message.includes('websocket')) {
      return ErrorCategory.NETWORK;
    }

    if (error.message.includes('database') || error.message.includes('sql') ||
        error.message.includes('connection') || error.message.includes('redis')) {
      return ErrorCategory.DATABASE;
    }

    if (error.message.includes('queue') || error.message.includes('bullmq') ||
        error.message.includes('job')) {
      return ErrorCategory.QUEUE;
    }

    if (error.message.includes('validation') || error.message.includes('schema') ||
        error.message.includes('invalid')) {
      return ErrorCategory.VALIDATION;
    }

    if (error.message.includes('timeout') || error.message.includes('deadline')) {
      return ErrorCategory.TIMEOUT;
    }

    return ErrorCategory.UNKNOWN;
  }

  /**
   * Attempts error recovery using registered strategies
   */
  private async attemptRecovery(error: Error, context: any): Promise<void> {
    const applicableStrategies = this.recoveryStrategies
      .filter(strategy => strategy.condition(error, context))
      .sort((a, b) => b.priority - a.priority);

    if (applicableStrategies.length === 0) {
      this.logger.debug('No recovery strategies applicable', { context: { error: error.message } });
      return;
    }

    this.logger.info('Attempting error recovery', {
      context: {
        error: error.message,
        strategies: applicableStrategies.map(s => s.name),
      },
    });

    for (let attempt = 1; attempt <= this.config.maxRecoveryAttempts; attempt++) {
      for (const strategy of applicableStrategies) {
        try {
          await strategy.action(error, context);

          this.logger.info('Recovery strategy succeeded', {
            context: {
              strategy: strategy.name,
              attempt,
            },
          });

          this.consecutiveErrors = 0;
          this.emit('recovery-successful', {
            error,
            strategy: strategy.name,
            attempt,
          });

          return;

        } catch (recoveryError) {
          this.logger.warn('Recovery strategy failed', {
            context: {
              strategy: strategy.name,
              attempt,
            },
          });

          this.emit('recovery-failed', {
            error,
            recoveryError,
            strategy: strategy.name,
            attempt,
          });
        }
      }

      // Wait before retrying
      if (attempt < this.config.maxRecoveryAttempts) {
        await this.sleep(this.config.recoveryDelayMs);
      }
    }

    this.logger.error('All recovery strategies failed', error, {
      context: {
        attempts: this.config.maxRecoveryAttempts,
        strategies: applicableStrategies.map(s => s.name),
      },
    });
  }

  /**
   * Sets up default recovery strategies
   */
  private setupDefaultRecoveryStrategies(): void {
    // Memory cleanup strategy
    this.addRecoveryStrategy({
      name: 'memory-cleanup',
      condition: (error, context) => {
        return error.message.includes('ENOMEM') || error.message.includes('heap') ||
               (process.memoryUsage().heapUsed / process.memoryUsage().heapTotal) > 0.9;
      },
      action: async () => {
        if (global.gc) {
          global.gc();
        }
        this.logger.info('Memory cleanup performed');
      },
      priority: 10,
    });

    // Connection reset strategy
    this.addRecoveryStrategy({
      name: 'connection-reset',
      condition: (error, context) => {
        return error.message.includes('ECONNRESET') || error.message.includes('socket') ||
               error.message.includes('connection');
      },
      action: async () => {
        this.logger.info('Connection reset strategy triggered');
        // Implementation would depend on specific connections
        this.emit('connection-reset-required');
      },
      priority: 8,
    });

    // Cache cleanup strategy
    this.addRecoveryStrategy({
      name: 'cache-cleanup',
      condition: (error, context) => {
        return this.errorHistory.length > this.config.maxErrorHistory * 0.8;
      },
      action: async () => {
        this.errorHistory = this.errorHistory.slice(-Math.floor(this.config.maxErrorHistory * 0.5));
        this.logger.info('Cache cleanup performed', {
          context: {
            oldSize: this.errorHistory.length + Math.floor(this.config.maxErrorHistory * 0.5),
            newSize: this.errorHistory.length,
          },
        });
      },
      priority: 5,
    });
  }

  /**
   * Adds a custom recovery strategy
   */
  addRecoveryStrategy(strategy: RecoveryStrategy): void {
    this.recoveryStrategies.push(strategy);
    this.recoveryStrategies.sort((a, b) => b.priority - a.priority);

    this.logger.info('Recovery strategy added', {
      context: {
        name: strategy.name,
        priority: strategy.priority,
        totalStrategies: this.recoveryStrategies.length,
      },
    });
  }

  /**
   * Removes a recovery strategy
   */
  removeRecoveryStrategy(name: string): void {
    const index = this.recoveryStrategies.findIndex(s => s.name === name);
    if (index !== -1) {
      this.recoveryStrategies.splice(index, 1);
      this.logger.info('Recovery strategy removed', {
        context: { name, totalStrategies: this.recoveryStrategies.length },
      });
    }
  }

  /**
   * Starts background tasks
   */
  private startBackgroundTasks(): void {
    if (this.config.enableErrorDigest) {
      this.digestTimer = setInterval(() => {
        this.generateErrorDigest();
      }, this.config.errorDigestIntervalMs);
    }

    if (this.config.enableHealthCheck) {
      this.healthCheckTimer = setInterval(() => {
        this.performHealthCheck();
      }, this.config.healthCheckIntervalMs);
    }

    if (this.config.enableMetrics) {
      this.metricsTimer = setInterval(() => {
        this.collectMetrics();
      }, this.config.metricsIntervalMs);
    }
  }

  /**
   * Generates and emits error digest
   */
  private generateErrorDigest(): void {
    if (this.errorHistory.length === 0) return;

    const now = new Date();
    const oneHourAgo = new Date(now.getTime() - 3600000);

    const recentErrors = this.errorHistory.filter(e => e.timestamp > oneHourAgo);

    // Group errors by category and severity
    const errorsByCategory: Record<string, number> = {};
    const errorsBySeverity: Record<string, number> = {};
    const errorCounts: Map<string, { count: number; last: Date; message: string; component: string }> = new Map();

    recentErrors.forEach(({ error, context }) => {
      const category = this.classifyErrorCategory(error, context);
      const severity = this.classifyErrorSeverity(error, context);
      const key = `${error.name}:${error.message}`;

      errorsByCategory[category] = (errorsByCategory[category] || 0) + 1;
      errorsBySeverity[severity] = (errorsBySeverity[severity] || 0) + 1;

      if (errorCounts.has(key)) {
        const existing = errorCounts.get(key)!;
        existing.count++;
        (existing as any).lastOccurrence = new Date(); // Fixed property name
      } else {
        errorCounts.set(key, {
          count: 1,
          lastOccurrence: new Date(), // Fixed property name
          message: error.message,
          component: context.component || 'unknown',
        } as any);
      }
    });

    // Get top errors
    const topErrors = Array.from(errorCounts.entries())
      .map(([key, data]) => ({ ...(data as any) }))
      .sort((a, b) => b.count - a.count)
      .slice(0, 10) as any;

    const digest: ErrorDigest = {
      timestamp: now,
      totalErrors: recentErrors.length,
      errorsByCategory,
      errorsBySeverity,
      topErrors,
      systemHealth: {
        memoryUsage: process.memoryUsage(),
        uptime: process.uptime(),
        activeHandles: (process as any)._getActiveHandles().length,
        activeRequests: (process as any)._getActiveRequests().length,
      },
    };

    this.emit('error-digest', digest);

    // Log summary
    this.logger.info('Error digest generated', {
      context: {
        totalErrors: digest.totalErrors,
        topErrorsCount: topErrors.length,
        memoryUsageMb: Math.round(digest.systemHealth.memoryUsage.heapUsed / 1024 / 1024),
      },
    });
  }

  /**
   * Performs system health check
   */
  private performHealthCheck(): void {
    const memoryUsage = process.memoryUsage();
    const uptime = process.uptime();
    const activeHandles = (process as any)._getActiveHandles().length;
    const activeRequests = (process as any)._getActiveRequests().length;

    const health: SystemHealth = {
      status: 'healthy',
      score: 100,
      issues: [],
      recommendations: [],
      metrics: {
        memoryUsage,
        uptime,
        activeHandles,
        activeRequests,
        errorRate: this.consecutiveErrors > 0 ? 0.1 : 0, // Simplified
        consecutiveErrors: this.consecutiveErrors,
        lastErrorTime: this.errorHistory.length > 0 ? this.errorHistory[this.errorHistory.length - 1].timestamp : undefined,
      },
    };

    // Check memory usage
    const memoryUsagePercent = (memoryUsage.heapUsed / memoryUsage.heapTotal) * 100;
    if (memoryUsagePercent > 90) {
      health.status = 'critical';
      health.score -= 40;
      health.issues.push(`High memory usage: ${memoryUsagePercent.toFixed(1)}%`);
      health.recommendations.push('Consider implementing memory cleanup or scaling');
    } else if (memoryUsagePercent > 75) {
      health.status = 'degraded';
      health.score -= 20;
      health.issues.push(`Elevated memory usage: ${memoryUsagePercent.toFixed(1)}%`);
      health.recommendations.push('Monitor memory usage closely');
    }

    // Check consecutive errors
    if (this.consecutiveErrors > 20) {
      health.status = 'critical';
      health.score -= 30;
      health.issues.push(`High consecutive errors: ${this.consecutiveErrors}`);
      health.recommendations.push('Investigate recent errors for root cause');
    } else if (this.consecutiveErrors > 10) {
      health.status = 'degraded';
      health.score -= 15;
      health.issues.push(`Elevated consecutive errors: ${this.consecutiveErrors}`);
      health.recommendations.push('Monitor error trends');
    }

    // Check active handles
    if (activeHandles > 1000) {
      health.status = 'degraded';
      health.score -= 10;
      health.issues.push(`High active handles: ${activeHandles}`);
      health.recommendations.push('Check for resource leaks');
    }

    // Check uptime (for very long running processes)
    if (uptime > 7 * 24 * 3600) { // 7 days
      health.score -= 5;
      health.recommendations.push('Consider scheduled restarts for long-running processes');
    }

    this.emit('health-check', health);

    this.logger.info('Health check completed', {
      context: {
        status: health.status,
        score: health.score,
        issues: health.issues.length,
        memoryUsageMb: Math.round(memoryUsage.heapUsed / 1024 / 1024),
        consecutiveErrors: this.consecutiveErrors,
      },
    });
  }

  /**
   * Collects system metrics
   */
  private collectMetrics(): void {
    const metrics = {
      timestamp: new Date(),
      uptime: process.uptime(),
      memoryUsage: process.memoryUsage(),
      cpuUsage: process.cpuUsage(),
      activeHandles: (process as any)._getActiveHandles().length,
      activeRequests: (process as any)._getActiveRequests().length,
      errorHistorySize: this.errorHistory.length,
      consecutiveErrors: this.consecutiveErrors,
      recoveryStrategies: this.recoveryStrategies.length,
    };

    this.emit('metrics', metrics);
  }

  /**
   * Determines if emergency shutdown is needed
   */
  private shouldEmergencyShutdown(error: Error, context: any): boolean {
    // Check for critical system errors
    if (error.message.includes('EMFILE') || error.message.includes('ENFILE')) {
      return true;
    }

    // Check for excessive consecutive errors
    if (this.consecutiveErrors > 50) {
      return true;
    }

    // Check for memory exhaustion
    const memoryUsage = process.memoryUsage();
    const memoryUsagePercent = (memoryUsage.heapUsed / memoryUsage.heapTotal) * 100;
    if (memoryUsagePercent > 95) {
      return true;
    }

    return false;
  }

  /**
   * Performs graceful shutdown
   */
  private async gracefulShutdown(reason: string): Promise<void> {
    if (this.isShuttingDown) return;

    this.isShuttingDown = true;
    this.logger.info('Initiating graceful shutdown', {
      context: { reason },
    });

    this.emit('shutdown-initiated', { reason });

    // Clear timers
    if (this.digestTimer) {
      clearInterval(this.digestTimer);
    }
    if (this.healthCheckTimer) {
      clearInterval(this.healthCheckTimer);
    }
    if (this.metricsTimer) {
      clearInterval(this.metricsTimer);
    }

    // Give some time for cleanup
    setTimeout(() => {
      this.logger.info('Graceful shutdown completed', {
        context: { reason },
      });
      process.exit(reason.includes('uncaught-exception') ? 1 : 0);
    }, this.config.shutdownTimeoutMs);
  }

  /**
   * Sleep utility
   */
  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  /**
   * Gets current error history
   */
  getErrorHistory(limit?: number): Array<{ error: Error; timestamp: Date; context: any }> {
    return limit ? this.errorHistory.slice(-limit) : [...this.errorHistory];
  }

  /**
   * Gets system health status
   */
  getSystemHealth(): SystemHealth {
    const memoryUsage = process.memoryUsage();
    const uptime = process.uptime();
    const activeHandles = (process as any)._getActiveHandles().length;
    const activeRequests = (process as any)._getActiveRequests().length;

    let status: 'healthy' | 'degraded' | 'critical' = 'healthy';
    let score = 100;
    const issues: string[] = [];

    // Basic health assessment
    const memoryUsagePercent = (memoryUsage.heapUsed / memoryUsage.heapTotal) * 100;
    if (memoryUsagePercent > 90) {
      status = 'critical';
      score -= 40;
      issues.push(`High memory usage: ${memoryUsagePercent.toFixed(1)}%`);
    } else if (memoryUsagePercent > 75 || this.consecutiveErrors > 10) {
      status = 'degraded';
      score -= 20;
      if (memoryUsagePercent > 75) {
        issues.push(`Elevated memory usage: ${memoryUsagePercent.toFixed(1)}%`);
      }
      if (this.consecutiveErrors > 10) {
        issues.push(`Elevated consecutive errors: ${this.consecutiveErrors}`);
      }
    }

    return {
      status,
      score,
      issues,
      recommendations: issues.map(issue => `Investigate: ${issue}`),
      metrics: {
        memoryUsage,
        uptime,
        activeHandles,
        activeRequests,
        errorRate: this.consecutiveErrors > 0 ? 0.1 : 0,
        consecutiveErrors: this.consecutiveErrors,
        lastErrorTime: this.errorHistory.length > 0 ? this.errorHistory[this.errorHistory.length - 1].timestamp : undefined,
      },
    };
  }

  /**
   * Gets recovery strategies
   */
  getRecoveryStrategies(): RecoveryStrategy[] {
    return [...this.recoveryStrategies];
  }

  /**
   * Destroys the global error handler
   */
  destroy(): void {
    this.gracefulShutdown('manual-destroy');
  }
}

// =============================================================================
// Default Instance and Exports
// =============================================================================

let globalErrorHandler: GlobalErrorHandler | null = null;

/**
 * Gets the global error handler instance
 */
export function getGlobalErrorHandler(config?: Partial<GlobalErrorConfig>): GlobalErrorHandler {
  if (!globalErrorHandler) {
    globalErrorHandler = new GlobalErrorHandler(config);
  }
  return globalErrorHandler;
}

/**
 * Initializes the global error handler if not already done
 */
export function initializeGlobalErrorHandler(config?: Partial<GlobalErrorConfig>): GlobalErrorHandler {
  return getGlobalErrorHandler(config);
}

export default {
  GlobalErrorHandler,
  getGlobalErrorHandler,
  initializeGlobalErrorHandler,
};
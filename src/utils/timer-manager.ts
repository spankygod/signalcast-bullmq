/**
 * Centralized Timer Management System
 *
 * Provides comprehensive timer tracking, cleanup, and leak prevention
 * for all setTimeout, setInterval, and setImmediate operations across the application.
 *
 * Features:
 * - Automatic timer tracking and cleanup
 * - Leak detection and prevention
 * - Graceful shutdown handling
 * - Memory pressure monitoring
 * - Comprehensive logging and metrics
 */

import { logger, createComponentLogger } from './logger';

// =============================================================================
// Types and Interfaces
// =============================================================================

export type TimerType = 'timeout' | 'interval' | 'immediate';

export interface TimerInfo {
  id: string;
  type: TimerType;
  handler: Function;
  delay?: number;
  interval?: number;
  createdAt: number;
  clearedAt?: number;
  isActive: boolean;
  component: string;
  description?: string;
  stackTrace?: string;
}

export interface TimerMetrics {
  totalCreated: number;
  totalCleared: number;
  activeCount: number;
  maxActiveCount: number;
  averageLifetime: number;
  leakDetectionCount: number;
  memoryPressureCleanups: number;
  componentStats: Record<string, {
    created: number;
    cleared: number;
    active: number;
  }>;
}

export interface TimerManagerConfig {
  enableLeakDetection: boolean;
  leakDetectionInterval: number;
  maxTimerAge: number;
  maxActiveTimers: number;
  enableStackTrace: boolean;
  enableMetrics: boolean;
  metricsInterval: number;
  cleanupOnMemoryPressure: boolean;
  memoryPressureThreshold: number;
}

export interface TimerManagerStats {
  metrics: TimerMetrics;
  activeTimers: TimerInfo[];
  config: TimerManagerConfig;
  memoryUsage: NodeJS.MemoryUsage;
  isShuttingDown: boolean;
}

// =============================================================================
// Timer Manager Implementation
// =============================================================================

export class TimerManager {
  private static instance: TimerManager | null = null;
  private timers: Map<string, TimerInfo> = new Map();
  private config: TimerManagerConfig;
  private logger = createComponentLogger('timer-manager');
  private metrics: TimerMetrics;
  private leakDetectionTimer?: NodeJS.Timeout;
  private metricsTimer?: NodeJS.Timeout;
  private isShuttingDown = false;
  private componentCounters: Map<string, { created: number; cleared: number }> = new Map();

  constructor(config: Partial<TimerManagerConfig> = {}) {
    this.config = {
      enableLeakDetection: config.enableLeakDetection ?? true,
      leakDetectionInterval: config.leakDetectionInterval ?? 30000, // 30 seconds
      maxTimerAge: config.maxTimerAge ?? 300000, // 5 minutes
      maxActiveTimers: config.maxActiveTimers ?? 1000,
      enableStackTrace: config.enableStackTrace ?? false,
      enableMetrics: config.enableMetrics ?? true,
      metricsInterval: config.metricsInterval ?? 60000, // 1 minute
      cleanupOnMemoryPressure: config.cleanupOnMemoryPressure ?? true,
      memoryPressureThreshold: config.memoryPressureThreshold ?? 100 * 1024 * 1024, // 100MB
      ...config,
    };

    this.metrics = {
      totalCreated: 0,
      totalCleared: 0,
      activeCount: 0,
      maxActiveCount: 0,
      averageLifetime: 0,
      leakDetectionCount: 0,
      memoryPressureCleanups: 0,
      componentStats: {},
    };

    this.setupLeakDetection();
    this.setupMetricsCollection();
    this.setupGracefulShutdown();

    this.logger.info('Timer manager initialized', {
      context: {
        config: this.config,
      },
    });
  }

  /**
   * Gets the singleton TimerManager instance
   */
  static getInstance(config?: Partial<TimerManagerConfig>): TimerManager {
    if (TimerManager.instance === null) {
      TimerManager.instance = new TimerManager(config);
    }
    return TimerManager.instance;
  }

  /**
   * Creates a tracked timeout
   */
  setTimeout(
    handler: Function,
    delay: number,
    component: string,
    description?: string
  ): NodeJS.Timeout {
    if (this.isShuttingDown) {
      throw new Error('TimerManager is shutting down, cannot create new timers');
    }

    this.checkTimerLimits();

    const timerId = this.generateTimerId('timeout');
    const timer = setTimeout(() => {
      this.executeHandler(timerId, handler);
    }, delay);

    const timerInfo: TimerInfo = {
      id: timerId,
      type: 'timeout',
      handler,
      delay,
      createdAt: Date.now(),
      isActive: true,
      component,
      description,
      stackTrace: this.config.enableStackTrace ? new Error().stack : undefined,
    };

    this.timers.set(timerId, timerInfo);
    this.timers.set(String((timer as any)._onTimeout), timerInfo); // Store reference for cleanup

    this.updateMetrics('created', component);
    this.logger.debug('Timer created', {
      context: {
        timerId,
        type: 'timeout',
        delay,
        component,
        description,
        activeCount: this.timers.size,
      },
    });

    return timer;
  }

  /**
   * Creates a tracked interval
   */
  setInterval(
    handler: Function,
    interval: number,
    component: string,
    description?: string
  ): NodeJS.Timeout {
    if (this.isShuttingDown) {
      throw new Error('TimerManager is shutting down, cannot create new timers');
    }

    this.checkTimerLimits();

    const timerId = this.generateTimerId('interval');
    const timer = setInterval(() => {
      this.executeHandler(timerId, handler);
    }, interval);

    const timerInfo: TimerInfo = {
      id: timerId,
      type: 'interval',
      handler,
      interval,
      createdAt: Date.now(),
      isActive: true,
      component,
      description,
      stackTrace: this.config.enableStackTrace ? new Error().stack : undefined,
    };

    this.timers.set(timerId, timerInfo);
    this.timers.set(String((timer as any)._onTimeout), timerInfo); // Store reference for cleanup

    this.updateMetrics('created', component);
    this.logger.debug('Timer created', {
      context: {
        timerId,
        type: 'interval',
        interval,
        component,
        description,
        activeCount: this.timers.size,
      },
    });

    return timer;
  }

  /**
   * Creates a tracked immediate
   */
  setImmediate(
    handler: Function,
    component: string,
    description?: string
  ): NodeJS.Immediate {
    if (this.isShuttingDown) {
      throw new Error('TimerManager is shutting down, cannot create new timers');
    }

    this.checkTimerLimits();

    const timerId = this.generateTimerId('immediate');
    const immediate = setImmediate(() => {
      this.executeHandler(timerId, handler);
    });

    const timerInfo: TimerInfo = {
      id: timerId,
      type: 'immediate',
      handler,
      createdAt: Date.now(),
      isActive: true,
      component,
      description,
      stackTrace: this.config.enableStackTrace ? new Error().stack : undefined,
    };

    this.timers.set(timerId, timerInfo);
    this.timers.set(String((immediate as any)._onImmediate), timerInfo); // Store reference for cleanup

    this.updateMetrics('created', component);
    this.logger.debug('Timer created', {
      context: {
        timerId,
        type: 'immediate',
        component,
        description,
        activeCount: this.timers.size,
      },
    });

    return immediate;
  }

  /**
   * Clears a timeout
   */
  clearTimeout(timer: NodeJS.Timeout): void {
    try {
      clearTimeout(timer);
      this.clearTimerByReference(timer);
    } catch (error) {
      this.logger.error('Failed to clear timeout', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Clears an interval
   */
  clearInterval(timer: NodeJS.Timeout): void {
    try {
      clearInterval(timer);
      this.clearTimerByReference(timer);
    } catch (error) {
      this.logger.error('Failed to clear interval', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Clears an immediate
   */
  clearImmediate(timer: NodeJS.Immediate): void {
    try {
      clearImmediate(timer);
      this.clearTimerByReference(timer);
    } catch (error) {
      this.logger.error('Failed to clear immediate', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Clears all timers for a specific component
   */
  clearComponentTimers(component: string): void {
    let clearedCount = 0;
    const timersToClear: Array<TimerInfo> = [];

    for (const timerInfo of this.timers.values()) {
      if (timerInfo.component === component && timerInfo.isActive) {
        timersToClear.push(timerInfo);
      }
    }

    for (const timerInfo of timersToClear) {
      this.clearTimerById(timerInfo.id);
      clearedCount++;
    }

    this.logger.info(`Cleared ${clearedCount} timers for component: ${component}`, {
      context: {
        component,
        clearedCount,
        remainingCount: this.timers.size,
      },
    });
  }

  /**
   * Clears all active timers
   */
  clearAllTimers(): void {
    const clearedCount = this.timers.size;

    for (const [timerId, timerInfo] of Array.from(this.timers.entries())) {
      if (timerInfo.isActive) {
        try {
          switch (timerInfo.type) {
            case 'timeout':
              // Find and clear the actual timeout
              for (const [key, info] of Array.from(this.timers.entries())) {
                if (info.id === timerId && key !== timerId) {
                  clearTimeout(key as any);
                  break;
                }
              }
              break;
            case 'interval':
              // Find and clear the actual interval
              for (const [key, info] of Array.from(this.timers.entries())) {
                if (info.id === timerId && key !== timerId) {
                  clearInterval(key as any);
                  break;
                }
              }
              break;
            case 'immediate':
              // Find and clear the actual immediate
              for (const [key, info] of Array.from(this.timers.entries())) {
                if (info.id === timerId && key !== timerId) {
                  clearImmediate(key as any);
                  break;
                }
              }
              break;
          }
        } catch (error) {
          this.logger.error('Failed to clear timer during cleanup', error instanceof Error ? error : new Error(String(error)), {
            context: { timerId },
          });
        }
      }
    }

    this.timers.clear();
    this.updateMetrics('cleared-all');

    this.logger.info(`Cleared all ${clearedCount} timers`, {
      context: {
        clearedCount,
      },
    });
  }

  /**
   * Gets timer manager statistics
   */
  getStats(): TimerManagerStats {
    const activeTimers = Array.from(this.timers.values()).filter(timer => timer.isActive);

    return {
      metrics: { ...this.metrics },
      activeTimers,
      config: { ...this.config },
      memoryUsage: process.memoryUsage(),
      isShuttingDown: this.isShuttingDown,
    };
  }

  /**
   * Performs health check on timer manager
   */
  performHealthCheck(): {
    isHealthy: boolean;
    issues: string[];
    stats: TimerManagerStats;
  } {
    const issues: string[] = [];
    const stats = this.getStats();

    // Check for too many active timers
    if (stats.metrics.activeCount > this.config.maxActiveTimers) {
      issues.push(`Too many active timers: ${stats.metrics.activeCount} > ${this.config.maxActiveTimers}`);
    }

    // Check for old timers
    const now = Date.now();
    const oldTimers = stats.activeTimers.filter(timer =>
      now - timer.createdAt > this.config.maxTimerAge
    );

    if (oldTimers.length > 0) {
      issues.push(`Found ${oldTimers.length} old timers (> ${this.config.maxTimerAge}ms)`);
    }

    // Check memory usage
    if (this.config.cleanupOnMemoryPressure) {
      const memUsage = process.memoryUsage();
      if (memUsage.heapUsed > this.config.memoryPressureThreshold) {
        issues.push(`Memory pressure detected: ${Math.round(memUsage.heapUsed / 1024 / 1024)}MB > ${Math.round(this.config.memoryPressureThreshold / 1024 / 1024)}MB`);
      }
    }

    return {
      isHealthy: issues.length === 0,
      issues,
      stats,
    };
  }

  /**
   * Shuts down the timer manager
   */
  async shutdown(): Promise<void> {
    if (this.isShuttingDown) {
      return;
    }

    this.isShuttingDown = true;
    this.logger.info('Shutting down timer manager');

    // Clear leak detection timer
    if (this.leakDetectionTimer) {
      clearTimeout(this.leakDetectionTimer);
      this.leakDetectionTimer = undefined;
    }

    // Clear metrics timer
    if (this.metricsTimer) {
      clearInterval(this.metricsTimer);
      this.metricsTimer = undefined;
    }

    // Clear all tracked timers
    this.clearAllTimers();

    this.logger.info('Timer manager shutdown completed');
  }

  // =============================================================================
  // Private Methods
  // =============================================================================

  private generateTimerId(type: TimerType): string {
    return `${type}_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
  }

  private executeHandler(timerId: string, handler: Function): void {
    try {
      const timerInfo = this.timers.get(timerId);
      if (timerInfo) {
        this.logger.debug('Executing timer handler', {
          context: {
            timerId,
            component: timerInfo.component,
            description: timerInfo.description,
          },
        });

        handler();

        // For timeouts and immediates, clear them after execution
        if (timerInfo.type !== 'interval') {
          this.clearTimerById(timerId);
        }
      }
    } catch (error) {
      this.logger.error('Timer handler execution failed', error instanceof Error ? error : new Error(String(error)), {
        context: { timerId },
      });
    }
  }

  private clearTimerByReference(timerRef: NodeJS.Timeout | NodeJS.Immediate): void {
    // Find timer info by reference - more precise matching to prevent race conditions
    const refKey = String(timerRef);
    const timerInfo = this.timers.get(refKey);

    if (timerInfo) {
      this.clearTimerById(timerInfo.id);
    } else {
      // Fallback: search for matching timer but be more careful
      for (const [key, info] of Array.from(this.timers.entries())) {
        if (key !== refKey && info.isActive && this.isMatchingTimerRef(key, timerRef)) {
          this.clearTimerById(info.id);
          break;
        }
      }
    }
  }

  private isMatchingTimerRef(key: string, timerRef: NodeJS.Timeout | NodeJS.Immediate): boolean {
    try {
      // More robust reference matching to prevent race conditions
      return key.includes(String(timerRef)) || String(timerRef).includes(key);
    } catch {
      return false;
    }
  }

  private clearTimerById(timerId: string): void {
    const timerInfo = this.timers.get(timerId);
    if (timerInfo && timerInfo.isActive) {
      timerInfo.clearedAt = Date.now();
      timerInfo.isActive = false;

      const lifetime = timerInfo.clearedAt - timerInfo.createdAt;
      this.updateLifetime(lifetime);

      // Update component stats
      const componentStats = this.componentCounters.get(timerInfo.component);
      if (componentStats) {
        componentStats.cleared++;
      }

      this.logger.debug('Timer cleared', {
        context: {
          timerId,
          component: timerInfo.component,
          lifetime,
        },
      });
    }
  }

  private updateMetrics(action: 'created' | 'cleared-all', component?: string): void {
    if (action === 'created' && component) {
      this.metrics.totalCreated++;
      this.metrics.activeCount++;

      if (!this.componentCounters.has(component)) {
        this.componentCounters.set(component, { created: 0, cleared: 0 });
      }
      const counter = this.componentCounters.get(component)!;
      counter.created++;

    } else if (action === 'cleared-all') {
      this.metrics.totalCleared += this.metrics.activeCount;
      this.metrics.activeCount = 0;

      for (const [component, counter] of this.componentCounters) {
        counter.cleared += counter.created;
        counter.created = 0;
      }
    }

    this.metrics.maxActiveCount = Math.max(this.metrics.maxActiveCount, this.metrics.activeCount);
  }

  private updateLifetime(lifetime: number): void {
    if (this.metrics.totalCleared === 0) {
      this.metrics.averageLifetime = lifetime;
    } else {
      // Calculate running average
      this.metrics.averageLifetime =
        (this.metrics.averageLifetime * this.metrics.totalCleared + lifetime) / (this.metrics.totalCleared + 1);
    }

    this.metrics.totalCleared++;
    this.metrics.activeCount--;
  }

  private checkTimerLimits(): void {
    if (this.metrics.activeCount >= this.config.maxActiveTimers) {
      this.metrics.leakDetectionCount++;
      throw new Error(`Maximum active timers limit reached: ${this.config.maxActiveTimers}`);
    }

    // Check memory pressure
    if (this.config.cleanupOnMemoryPressure) {
      const memUsage = process.memoryUsage();
      if (memUsage.heapUsed > this.config.memoryPressureThreshold) {
        this.performMemoryPressureCleanup();
      }
    }
  }

  private performMemoryPressureCleanup(): void {
    this.metrics.memoryPressureCleanups++;

    const now = Date.now();
    const oldTimers: string[] = [];

    for (const [timerId, timerInfo] of this.timers.entries()) {
      if (timerInfo.isActive && (now - timerInfo.createdAt) > (this.config.maxTimerAge / 2)) {
        oldTimers.push(timerId);
      }
    }

    for (const timerId of oldTimers) {
      this.clearTimerById(timerId);
    }

    this.logger.warn('Memory pressure cleanup performed', {
      context: {
        clearedTimers: oldTimers.length,
        memoryUsage: process.memoryUsage(),
      },
    });
  }

  private setupLeakDetection(): void {
    if (!this.config.enableLeakDetection) {
      return;
    }

    this.leakDetectionTimer = setTimeout(() => {
      this.detectTimerLeaks();
      this.setupLeakDetection(); // Reschedule
    }, this.config.leakDetectionInterval);
  }

  private detectTimerLeaks(): void {
    if (this.isShuttingDown) {
      return;
    }

    const now = Date.now();
    const leakedTimers: TimerInfo[] = [];

    for (const timerInfo of this.timers.values()) {
      if (timerInfo.isActive && (now - timerInfo.createdAt) > this.config.maxTimerAge) {
        leakedTimers.push(timerInfo);
      }
    }

    if (leakedTimers.length > 0) {
      this.metrics.leakDetectionCount++;

      this.logger.warn('Timer leak detected', {
        context: {
          leakedTimerCount: leakedTimers.length,
          maxAge: this.config.maxTimerAge,
          timers: leakedTimers.map(timer => ({
            id: timer.id,
            type: timer.type,
            component: timer.component,
            description: timer.description,
            age: now - timer.createdAt,
          })),
        },
      });

      // Optionally clear leaked timers
      for (const timerInfo of leakedTimers) {
        this.clearTimerById(timerInfo.id);
      }
    }
  }

  private setupMetricsCollection(): void {
    if (!this.config.enableMetrics) {
      return;
    }

    this.metricsTimer = setInterval(() => {
      this.collectMetrics();
    }, this.config.metricsInterval);
  }

  private collectMetrics(): void {
    // Update component statistics
    this.metrics.componentStats = {};

    for (const [component, counter] of this.componentCounters) {
      const activeTimers = Array.from(this.timers.values())
        .filter(timer => timer.component === component && timer.isActive);

      this.metrics.componentStats[component] = {
        created: counter.created,
        cleared: counter.cleared,
        active: activeTimers.length,
      };
    }

    this.logger.debug('Timer metrics collected', {
      context: {
        ...this.metrics,
        activeTimersByType: this.getActiveTimersByType(),
      },
    });
  }

  private getActiveTimersByType(): Record<TimerType, number> {
    const counts = { timeout: 0, interval: 0, immediate: 0 };

    for (const timerInfo of this.timers.values()) {
      if (timerInfo.isActive) {
        counts[timerInfo.type]++;
      }
    }

    return counts;
  }

  private setupGracefulShutdown(): void {
    const cleanup = async () => {
      try {
        await this.shutdown();
      } catch (error) {
        console.error('Error during timer manager shutdown:', error);
      }
    };

    process.on('exit', cleanup);
    process.on('SIGINT', cleanup);
    process.on('SIGTERM', cleanup);
    process.on('SIGUSR2', cleanup);
    process.on('uncaughtException', cleanup);
    process.on('unhandledRejection', cleanup);
  }
}

// =============================================================================
// Global Instance and Convenience Functions
// =============================================================================

let _timerManager: TimerManager | null = null;

/**
 * Gets the global timer manager instance
 */
export function getTimerManager(config?: Partial<TimerManagerConfig>): TimerManager {
  if (_timerManager === null) {
    _timerManager = TimerManager.getInstance(config);
  }
  return _timerManager;
}

/**
 * Creates a tracked timeout using the global timer manager
 */
export function createTimer(
  handler: Function,
  delay: number,
  component: string,
  description?: string
): NodeJS.Timeout {
  return getTimerManager().setTimeout(handler, delay, component, description);
}

/**
 * Creates a tracked interval using the global timer manager
 */
export function createInterval(
  handler: Function,
  interval: number,
  component: string,
  description?: string
): NodeJS.Timeout {
  return getTimerManager().setInterval(handler, interval, component, description);
}

/**
 * Creates a tracked immediate using the global timer manager
 */
export function createImmediate(
  handler: Function,
  component: string,
  description?: string
): NodeJS.Immediate {
  return getTimerManager().setImmediate(handler, component, description);
}

/**
 * Clears a timer using the global timer manager
 */
export function clearTimer(timer: NodeJS.Timeout | NodeJS.Immediate): void {
  const manager = getTimerManager();
  if (typeof timer === 'object' && 'refresh' in timer) {
    manager.clearTimeout(timer as NodeJS.Timeout);
  } else {
    manager.clearImmediate(timer as NodeJS.Immediate);
  }
}

/**
 * Clears all timers for a component using the global timer manager
 */
export function clearComponentTimers(component: string): void {
  getTimerManager().clearComponentTimers(component);
}

/**
 * Shuts down the global timer manager
 */
export async function shutdownTimerManager(): Promise<void> {
  if (_timerManager) {
    await _timerManager.shutdown();
    _timerManager = null;
  }
}

// =============================================================================
// Export
// =============================================================================

export default {
  TimerManager,
  getTimerManager,
  createTimer,
  createInterval,
  createImmediate,
  clearTimer,
  clearComponentTimers,
  shutdownTimerManager,
};
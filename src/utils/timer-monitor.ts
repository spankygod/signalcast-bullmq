/**
 * Timer Monitor and Health Check System
 *
 * Provides comprehensive monitoring, reporting, and alerting for timer health
 * across the entire application. Integrates with the TimerManager for real-time
 * monitoring and leak detection.
 */

import { EventEmitter } from 'events';
import { logger, createComponentLogger } from './logger';
import { getTimerManager, TimerManagerStats } from './timer-manager';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface TimerAlert {
  id: string;
  type: 'leak' | 'memory-pressure' | 'limit-exceeded' | 'health-check-failed';
  severity: 'low' | 'medium' | 'high' | 'critical';
  message: string;
  timestamp: Date;
  component?: string;
  metadata: Record<string, any>;
  resolved?: boolean;
  resolvedAt?: Date;
}

export interface TimerHealthReport {
  timestamp: Date;
  overall: {
    isHealthy: boolean;
    totalTimers: number;
    activeTimers: number;
    memoryUsage: NodeJS.MemoryUsage;
    alerts: {
      total: number;
      active: number;
      critical: number;
      high: number;
      medium: number;
      low: number;
    };
  };
  components: Record<string, {
    timerCount: number;
    averageAge: number;
    oldestTimer: number;
    healthScore: number; // 0-100
    issues: string[];
  }>;
  alerts: TimerAlert[];
  recommendations: string[];
}

export interface TimerMonitorConfig {
  enabled: boolean;
  healthCheckInterval: number;
  alertThreshold: {
    maxActiveTimers: number;
    maxTimerAge: number;
    memoryUsageThreshold: number;
    errorRateThreshold: number;
  };
  notifications: {
    enableConsole: boolean;
    enableMetrics: boolean;
    enableAlerts: boolean;
    webhookUrl?: string;
  };
}

// =============================================================================
// Timer Monitor Implementation
// =============================================================================

export class TimerMonitor extends EventEmitter {
  private config: TimerMonitorConfig;
  private logger = createComponentLogger('timer-monitor');
  private timerManager = getTimerManager();
  private isMonitoring = false;
  private monitoringTimer?: NodeJS.Timeout;
  private alerts: Map<string, TimerAlert> = new Map();
  private healthHistory: TimerHealthReport[] = [];
  private maxHistorySize = 100;

  constructor(config: Partial<TimerMonitorConfig> = {}) {
    super();

    this.config = {
      enabled: config.enabled ?? true,
      healthCheckInterval: config.healthCheckInterval ?? 30000, // 30 seconds
      alertThreshold: {
        maxActiveTimers: config.alertThreshold?.maxActiveTimers ?? 500,
        maxTimerAge: config.alertThreshold?.maxTimerAge ?? 300000, // 5 minutes
        memoryUsageThreshold: config.alertThreshold?.memoryUsageThreshold ?? 200 * 1024 * 1024, // 200MB
        errorRateThreshold: config.alertThreshold?.errorRateThreshold ?? 0.1, // 10%
        ...config.alertThreshold,
      },
      notifications: {
        enableConsole: config.notifications?.enableConsole ?? true,
        enableMetrics: config.notifications?.enableMetrics ?? true,
        enableAlerts: config.notifications?.enableAlerts ?? true,
        webhookUrl: config.notifications?.webhookUrl,
        ...config.notifications,
      },
    };

    this.logger.info('Timer monitor initialized', {
      context: {
        config: this.config,
      },
    });
  }

  /**
   * Starts the monitoring process
   */
  startMonitoring(): void {
    if (this.isMonitoring || !this.config.enabled) {
      return;
    }

    this.isMonitoring = true;
    this.monitoringTimer = setInterval(() => {
      this.performHealthCheck();
    }, this.config.healthCheckInterval);

    this.logger.info('Timer monitoring started', {
      context: {
        interval: this.config.healthCheckInterval,
      },
    });

    this.emit('monitoring-started');
  }

  /**
   * Stops the monitoring process
   */
  stopMonitoring(): void {
    if (!this.isMonitoring) {
      return;
    }

    this.isMonitoring = false;

    if (this.monitoringTimer) {
      clearInterval(this.monitoringTimer);
      this.monitoringTimer = undefined;
    }

    this.logger.info('Timer monitoring stopped');
    this.emit('monitoring-stopped');
  }

  /**
   * Performs a comprehensive health check
   */
  async performHealthCheck(): Promise<TimerHealthReport> {
    try {
      const stats = this.timerManager.getStats();
      const healthCheck = this.timerManager.performHealthCheck();
      const memUsage = process.memoryUsage();

      const report: TimerHealthReport = {
        timestamp: new Date(),
        overall: {
          isHealthy: healthCheck.isHealthy,
          totalTimers: stats.metrics.totalCreated,
          activeTimers: stats.metrics.activeCount,
          memoryUsage: memUsage,
          alerts: {
            total: this.alerts.size,
            active: Array.from(this.alerts.values()).filter(a => !a.resolved).length,
            critical: Array.from(this.alerts.values()).filter(a => !a.resolved && a.severity === 'critical').length,
            high: Array.from(this.alerts.values()).filter(a => !a.resolved && a.severity === 'high').length,
            medium: Array.from(this.alerts.values()).filter(a => !a.resolved && a.severity === 'medium').length,
            low: Array.from(this.alerts.values()).filter(a => !a.resolved && a.severity === 'low').length,
          },
        },
        components: this.analyzeComponentHealth(stats.activeTimers),
        alerts: Array.from(this.alerts.values()).filter(a => !a.resolved),
        recommendations: [],
      };

      // Check for issues and create alerts
      await this.checkForIssues(report);

      // Generate recommendations
      report.recommendations = this.generateRecommendations(report);

      // Store in history
      this.addToHistory(report);

      // Emit report
      this.emit('health-report', report);

      // Log if not healthy
      if (!report.overall.isHealthy) {
        this.logger.warn('Timer health check failed', {
          context: {
            issues: healthCheck.issues,
            activeTimers: report.overall.activeTimers,
            memoryUsage: Math.round(memUsage.heapUsed / 1024 / 1024) + 'MB',
            alerts: report.alerts.length,
          },
        });
      }

      return report;
    } catch (error) {
      this.logger.error('Health check failed', error instanceof Error ? error : new Error(String(error)));

      const errorReport: TimerHealthReport = {
        timestamp: new Date(),
        overall: {
          isHealthy: false,
          totalTimers: 0,
          activeTimers: 0,
          memoryUsage: process.memoryUsage(),
          alerts: {
            total: 1,
            active: 1,
            critical: 1,
            high: 0,
            medium: 0,
            low: 0,
          },
        },
        components: {},
        alerts: [{
          id: 'health-check-error',
          type: 'health-check-failed',
          severity: 'critical',
          message: `Health check failed: ${error instanceof Error ? error.message : String(error)}`,
          timestamp: new Date(),
          metadata: { error: String(error) },
        }],
        recommendations: ['Restart timer monitoring system'],
      };

      this.emit('health-report', errorReport);
      return errorReport;
    }
  }

  /**
   * Gets the current health status
   */
  async getHealthStatus(): Promise<TimerHealthReport> {
    return this.performHealthCheck();
  }

  /**
   * Gets all alerts
   */
  getAlerts(includeResolved: boolean = false): TimerAlert[] {
    return Array.from(this.alerts.values()).filter(alert =>
      includeResolved || !alert.resolved
    );
  }

  /**
   * Creates an alert
   */
  createAlert(
    type: TimerAlert['type'],
    severity: TimerAlert['severity'],
    message: string,
    component?: string,
    metadata: Record<string, any> = {}
  ): void {
    const alert: TimerAlert = {
      id: `${type}-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
      type,
      severity,
      message,
      timestamp: new Date(),
      component,
      metadata,
    };

    this.alerts.set(alert.id, alert);

    if (this.config.notifications.enableAlerts) {
      this.handleAlert(alert);
    }

    this.emit('alert-created', alert);
  }

  /**
   * Resolves an alert
   */
  resolveAlert(alertId: string): boolean {
    const alert = this.alerts.get(alertId);
    if (alert && !alert.resolved) {
      alert.resolved = true;
      alert.resolvedAt = new Date();

      this.logger.info('Alert resolved', {
        context: {
          alertId,
          type: alert.type,
          severity: alert.severity,
          message: alert.message,
        },
      });

      this.emit('alert-resolved', alert);
      return true;
    }
    return false;
  }

  /**
   * Gets health history
   */
  getHealthHistory(limit?: number): TimerHealthReport[] {
    const history = [...this.healthHistory].reverse();
    return limit ? history.slice(0, limit) : history;
  }

  /**
   * Forces garbage collection and cleanup
   */
  forceCleanup(): void {
    this.logger.info('Forcing timer cleanup');

    try {
      // Force garbage collection if available
      if (global.gc) {
        global.gc();
      }

      // Clear old resolved alerts (older than 1 hour)
      const oneHourAgo = Date.now() - 60 * 60 * 1000;
      for (const [id, alert] of this.alerts.entries()) {
        if (alert.resolved && alert.resolvedAt && alert.resolvedAt.getTime() < oneHourAgo) {
          this.alerts.delete(id);
        }
      }

      this.logger.info('Timer cleanup completed', {
        context: {
          alertsCleared: this.alerts.size,
          memoryUsage: process.memoryUsage(),
        },
      });
    } catch (error) {
      this.logger.error('Forced cleanup failed', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Gets comprehensive monitoring statistics
   */
  getMonitoringStats(): {
    isMonitoring: boolean;
    alerts: {
      total: number;
      active: number;
      resolved: number;
      byType: Record<string, number>;
      bySeverity: Record<string, number>;
    };
    health: {
      lastCheck?: Date;
      isHealthy: boolean;
      issues: string[];
    };
    history: {
      size: number;
      maxSize: number;
    };
  } {
    const alerts = Array.from(this.alerts.values());
    const lastReport = this.healthHistory[this.healthHistory.length - 1];

    return {
      isMonitoring: this.isMonitoring,
      alerts: {
        total: alerts.length,
        active: alerts.filter(a => !a.resolved).length,
        resolved: alerts.filter(a => a.resolved).length,
        byType: alerts.reduce((acc, alert) => {
          acc[alert.type] = (acc[alert.type] || 0) + 1;
          return acc;
        }, {} as Record<string, number>),
        bySeverity: alerts.reduce((acc, alert) => {
          acc[alert.severity] = (acc[alert.severity] || 0) + 1;
          return acc;
        }, {} as Record<string, number>),
      },
      health: {
        lastCheck: lastReport?.timestamp,
        isHealthy: lastReport?.overall.isHealthy ?? true,
        issues: this.timerManager.performHealthCheck().issues,
      },
      history: {
        size: this.healthHistory.length,
        maxSize: this.maxHistorySize,
      },
    };
  }

  /**
   * Shuts down the monitor
   */
  async shutdown(): Promise<void> {
    this.stopMonitoring();
    this.alerts.clear();
    this.healthHistory = [];

    this.logger.info('Timer monitor shutdown completed');
    this.emit('shutdown');
  }

  // =============================================================================
  // Private Methods
  // =============================================================================

  private analyzeComponentHealth(activeTimers: any[]): Record<string, any> {
    const components: Record<string, any> = {};

    // Group timers by component
    const timersByComponent: Record<string, any[]> = {};
    for (const timer of activeTimers) {
      if (!timersByComponent[timer.component]) {
        timersByComponent[timer.component] = [];
      }
      timersByComponent[timer.component].push(timer);
    }

    // Analyze each component
    const now = Date.now();
    for (const [component, timers] of Object.entries(timersByComponent)) {
      const ages = timers.map((timer: any) => now - timer.createdAt);
      const averageAge = ages.reduce((sum: number, age: number) => sum + age, 0) / ages.length;
      const oldestTimer = Math.max(...ages);

      // Calculate health score (0-100)
      let healthScore = 100;
      if (timers.length > 50) healthScore -= 20; // Too many timers
      if (averageAge > 60000) healthScore -= 30; // Average age too high
      if (oldestTimer > 300000) healthScore -= 25; // Oldest timer too old
      healthScore = Math.max(0, healthScore);

      const issues: string[] = [];
      if (timers.length > 50) issues.push(`Too many timers: ${timers.length}`);
      if (averageAge > 60000) issues.push(`High average age: ${Math.round(averageAge / 1000)}s`);
      if (oldestTimer > 300000) issues.push(`Very old timer: ${Math.round(oldestTimer / 1000)}s`);

      components[component] = {
        timerCount: timers.length,
        averageAge: Math.round(averageAge),
        oldestTimer: Math.round(oldestTimer),
        healthScore,
        issues,
      };
    }

    return components;
  }

  private async checkForIssues(report: TimerHealthReport): Promise<void> {
    const now = Date.now();

    // Check timer count limit
    if (report.overall.activeTimers > this.config.alertThreshold.maxActiveTimers) {
      this.createAlert(
        'limit-exceeded',
        'high',
        `Too many active timers: ${report.overall.activeTimers} > ${this.config.alertThreshold.maxActiveTimers}`
      );
    }

    // Check memory usage
    if (report.overall.memoryUsage.heapUsed > this.config.alertThreshold.memoryUsageThreshold) {
      this.createAlert(
        'memory-pressure',
        'critical',
        `High memory usage: ${Math.round(report.overall.memoryUsage.heapUsed / 1024 / 1024)}MB`,
        undefined,
        { heapUsed: report.overall.memoryUsage.heapUsed }
      );
    }

    // Check for old timers
    for (const [component, health] of Object.entries(report.components)) {
      if (health.oldestTimer > this.config.alertThreshold.maxTimerAge) {
        this.createAlert(
          'leak',
          'medium',
          `Potential timer leak in ${component}: oldest timer is ${Math.round(health.oldestTimer / 1000)}s`,
          component,
          { oldestTimer: health.oldestTimer, timerCount: health.timerCount }
        );
      }

      // Check health score
      if (health.healthScore < 50) {
        this.createAlert(
          'health-check-failed',
          'medium',
          `Low health score for ${component}: ${health.healthScore}/100`,
          component,
          { healthScore: health.healthScore, issues: health.issues }
        );
      }
    }

    // Resolve old alerts that are no longer relevant
    for (const [id, alert] of this.alerts.entries()) {
      if (alert.resolved) continue;

      let shouldResolve = false;

      if (alert.type === 'memory-pressure' &&
          report.overall.memoryUsage.heapUsed < this.config.alertThreshold.memoryUsageThreshold * 0.8) {
        shouldResolve = true;
      }

      if (alert.type === 'limit-exceeded' &&
          report.overall.activeTimers < this.config.alertThreshold.maxActiveTimers * 0.8) {
        shouldResolve = true;
      }

      if (alert.component && report.components[alert.component]) {
        const componentHealth = report.components[alert.component];
        if (alert.type === 'leak' && componentHealth.oldestTimer < this.config.alertThreshold.maxTimerAge * 0.5) {
          shouldResolve = true;
        }
        if (alert.type === 'health-check-failed' && componentHealth.healthScore > 80) {
          shouldResolve = true;
        }
      }

      if (shouldResolve) {
        this.resolveAlert(id);
      }
    }
  }

  private generateRecommendations(report: TimerHealthReport): string[] {
    const recommendations: string[] = [];

    if (report.overall.activeTimers > this.config.alertThreshold.maxActiveTimers * 0.8) {
      recommendations.push('Consider reducing timer creation rate or increasing cleanup frequency');
    }

    if (report.overall.memoryUsage.heapUsed > this.config.alertThreshold.memoryUsageThreshold * 0.8) {
      recommendations.push('Memory usage is high, consider enabling memory pressure cleanup');
    }

    for (const [component, health] of Object.entries(report.components)) {
      if (health.healthScore < 70) {
        recommendations.push(`Investigate timer management in component: ${component}`);
      }
      if (health.timerCount > 20) {
        recommendations.push(`Component ${component} has many timers (${health.timerCount}), consider optimization`);
      }
    }

    if (report.overall.alerts.active > 5) {
      recommendations.push('High number of active alerts, review system health');
    }

    if (recommendations.length === 0) {
      recommendations.push('System health is good');
    }

    return recommendations;
  }

  private handleAlert(alert: TimerAlert): void {
    if (this.config.notifications.enableConsole) {
      const level = alert.severity === 'critical' ? 'error' :
                   alert.severity === 'high' ? 'warn' : 'info';

      this.logger[level](`Timer Alert [${alert.severity.toUpperCase()}]`, {
        context: {
          type: alert.type,
          message: alert.message,
          component: alert.component,
          metadata: alert.metadata,
        },
      });
    }

    // TODO: Add webhook notifications if configured
    if (this.config.notifications.webhookUrl) {
      // Implementation for webhook notifications would go here
    }
  }

  private addToHistory(report: TimerHealthReport): void {
    this.healthHistory.push(report);

    // Maintain history size limit
    if (this.healthHistory.length > this.maxHistorySize) {
      this.healthHistory.shift();
    }
  }
}

// =============================================================================
// Global Instance and Convenience Functions
// =============================================================================

let _timerMonitor: TimerMonitor | null = null;

/**
 * Gets the global timer monitor instance
 */
export function getTimerMonitor(config?: Partial<TimerMonitorConfig>): TimerMonitor {
  if (_timerMonitor === null) {
    _timerMonitor = new TimerMonitor(config);
  }
  return _timerMonitor;
}

/**
 * Starts timer monitoring with default configuration
 */
export function startTimerMonitoring(config?: Partial<TimerMonitorConfig>): TimerMonitor {
  const monitor = getTimerMonitor(config);
  monitor.startMonitoring();
  return monitor;
}

/**
 * Stops timer monitoring
 */
export function stopTimerMonitoring(): void {
  if (_timerMonitor) {
    _timerMonitor.stopMonitoring();
  }
}

/**
 * Gets current timer health status
 */
export async function getTimerHealth(): Promise<TimerHealthReport> {
  return getTimerMonitor().getHealthStatus();
}

/**
 * Creates a timer alert
 */
export function createTimerAlert(
  type: TimerAlert['type'],
  severity: TimerAlert['severity'],
  message: string,
  component?: string,
  metadata: Record<string, any> = {}
): void {
  getTimerMonitor().createAlert(type, severity, message, component, metadata);
}

// =============================================================================
// Export
// =============================================================================

export default {
  TimerMonitor,
  getTimerMonitor,
  startTimerMonitoring,
  stopTimerMonitoring,
  getTimerHealth,
  createTimerAlert,
};
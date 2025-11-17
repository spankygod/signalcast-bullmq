/**
 * Production Monitoring System
 * Comprehensive production monitoring with log aggregation, error monitoring, and SLA tracking
 * Provides complete visibility into system health and performance in production environments
 */

import { EventEmitter } from 'events';
import { logger, createComponentLogger } from '../utils/logger';
import { SystemMonitor, Alert } from './system-monitor';
import { PerformanceMetricsCollector } from './metrics-collector';
import { AlertManager } from './alert-manager';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface LogEntry {
  timestamp: number;
  level: 'trace' | 'debug' | 'info' | 'warn' | 'error' | 'fatal';
  message: string;
  component: string;
  operation?: string;
  jobId?: string;
  userId?: string;
  metadata?: Record<string, any>;
  stack?: string;
}

export interface ErrorEvent {
  id: string;
  timestamp: number;
  component: string;
  operation: string;
  error: {
    type: string;
    message: string;
    stack: string;
    code?: string;
  };
  context: Record<string, any>;
  severity: 'critical' | 'high' | 'medium' | 'low';
  handled: boolean;
}

export interface SLAMetrics {
  target: number; // target uptime percentage
  achieved: number; // actual uptime percentage
  incidents: number;
  downtime: number; // in milliseconds
  lastIncident?: number;
  compliance: boolean; // whether SLA is met
}

export interface LogAggregationConfig {
  enableLogAggregation: boolean;
  maxLogSize: number;
  logRetentionPeriod: number;
  enableLogAnalysis: boolean;
  errorPatterns: {
    [pattern: string]: {
      severity: 'critical' | 'high' | 'medium' | 'low';
      alert: boolean;
    };
  };
  logLevelFilter: string[];
  enableLogCorrelation: boolean;
}

export interface ErrorTrackingConfig {
  enableErrorTracking: boolean;
  maxErrorsPerMinute: number;
  enableErrorAnalysis: boolean;
  errorAggregationWindow: number;
  errorSeverityMapping: {
    [errorType: string]: 'critical' | 'high' | 'medium' | 'low';
  };
  enableErrorAlerts: boolean;
}

export interface SLATrackingConfig {
  enableSLATracking: boolean;
  slaTargets: {
    systemUptime: number; // percentage
    apiUptime: number;
    errorRate: number; // percentage
    responseTime: number; // milliseconds
    throughput: number; // operations per second
  };
  monitoringIntervals: {
    realTime: number; // milliseconds
    hourly: number;
    daily: number;
    weekly: number;
  };
  alertThresholds: {
    violationThreshold: number; // percentage deviation
    recoveryThreshold: number;
  };
}

export interface ProductionMonitoringConfig {
  enableProductionMonitoring: boolean;
  logAggregation: LogAggregationConfig;
  errorTracking: ErrorTrackingConfig;
  slaTracking: SLATrackingConfig;
  enableAutoScaling: boolean;
  enableCapacityPlanning: boolean;
  enableCostMonitoring: boolean;
  enableComplianceReporting: boolean;
}

export interface ProductionMetrics {
  timestamp: number;
  system: {
    uptime: number;
    cpu: {
      usage: number;
      cores: number;
      load: number[];
    };
    memory: {
      used: number;
      total: number;
      percentage: number;
    };
    disk: {
      used: number;
      total: number;
      percentage: number;
    };
  };
  application: {
    requests: {
      total: number;
      successful: number;
      failed: number;
      rate: number;
    };
    responseTime: {
      average: number;
      p95: number;
      p99: number;
    };
    errorRate: number;
    throughput: {
      jobsPerSecond: number;
      messagesPerSecond: number;
    };
  };
  sla: {
    uptime: SLAMetrics;
    errorRate: SLAMetrics;
    responseTime: SLAMetrics;
  };
  alerts: {
    total: number;
    critical: number;
    high: number;
    medium: number;
    low: number;
    resolved: number;
    pending: number;
  };
  logs: {
    total: number;
    errors: number;
    warnings: number;
    info: number;
    debug: number;
    errorRate: number;
  };
}

export interface ComplianceReport {
  timestamp: number;
  period: 'hourly' | 'daily' | 'weekly' | 'monthly';
  compliance: {
    overall: boolean;
    components: Record<string, {
      passed: number;
      failed: number;
      score: number;
    }>;
  };
  violations: {
    critical: number;
    high: number;
    medium: number;
    low: number;
  };
  recommendations: string[];
  score: number;
}

export interface CapacityPlanningData {
  timestamp: number;
  currentLoad: {
    cpu: number;
    memory: number;
    disk: number;
    network: number;
  };
  projectedLoad: {
    nextHour: number;
    nextDay: number;
    nextWeek: number;
  };
  recommendations: {
    scaling: string;
    resource: string;
    timeline: string;
    impact: string;
  };
  capacityMetrics: {
    currentCapacity: number;
    projectedCapacity: number;
    utilization: number;
    available: number;
  };
}

// =============================================================================
// Constants and Configuration
// =============================================================================

const DEFAULT_LOG_AGGREGATION_CONFIG: LogAggregationConfig = {
  enableLogAggregation: true,
  maxLogSize: 1000000, // 1 million log entries
  logRetentionPeriod: 86400000, // 24 hours
  enableLogAnalysis: true,
  errorPatterns: {
    'connection.*refused': { severity: 'high', alert: true },
    'timeout.*error': { severity: 'medium', alert: true },
    'out.*of.*memory': { severity: 'critical', alert: true },
    'null.*pointer': { severity: 'high', alert: true },
    'failed.*authentication': { severity: 'high', alert: true },
    'database.*error': { severity: 'medium', alert: true },
  },
  logLevelFilter: ['info', 'warn', 'error', 'fatal'],
  enableLogCorrelation: true,
};

const DEFAULT_ERROR_TRACKING_CONFIG: ErrorTrackingConfig = {
  enableErrorTracking: true,
  maxErrorsPerMinute: 100,
  enableErrorAnalysis: true,
  errorAggregationWindow: 300000, // 5 minutes
  errorSeverityMapping: {
    'ConnectionError': 'high',
    'TimeoutError': 'medium',
    'AuthenticationError': 'high',
    'DatabaseError': 'medium',
    'ValidationError': 'low',
    'NotFoundError': 'low',
    'InternalError': 'critical',
  },
  enableErrorAlerts: true,
};

const DEFAULT_SLA_TRACKING_CONFIG: SLATrackingConfig = {
  enableSLATracking: true,
  slaTargets: {
    systemUptime: 99.9, // 99.9% uptime
    apiUptime: 99.5, // 99.5% uptime
    errorRate: 0.5, // 0.5% error rate
    responseTime: 500, // 500ms
    throughput: 1000, // 1000 operations per second
  },
  monitoringIntervals: {
    realTime: 60000, // 1 minute
    hourly: 3600000, // 1 hour
    daily: 86400000, // 1 day
    weekly: 604800000, // 1 week
  },
  alertThresholds: {
    violationThreshold: 10, // 10% deviation
    recoveryThreshold: 5, // 5% recovery
  },
};

const DEFAULT_PRODUCTION_MONITORING_CONFIG: ProductionMonitoringConfig = {
  enableProductionMonitoring: true,
  logAggregation: DEFAULT_LOG_AGGREGATION_CONFIG,
  errorTracking: DEFAULT_ERROR_TRACKING_CONFIG,
  slaTracking: DEFAULT_SLA_TRACKING_CONFIG,
  enableAutoScaling: false,
  enableCapacityPlanning: true,
  enableCostMonitoring: false,
  enableComplianceReporting: true,
};

// =============================================================================
// Production Monitoring Class
// =============================================================================

export class ProductionMonitor extends EventEmitter {
  private systemMonitor: SystemMonitor;
  private metricsCollector: PerformanceMetricsCollector;
  private alertManager: AlertManager;
  private config: ProductionMonitoringConfig;
  private logs: LogEntry[] = [];
  private errors: ErrorEvent[] = [];
  private slaMetrics: Map<string, SLAMetrics[]> = new Map();
  private complianceReports: ComplianceReport[] = [];
  private capacityData: CapacityPlanningData[] = [];
  private errorRateTracker: Map<string, { count: number; windowStart: number; firstError: number }> = new Map();
  private uptimeTracker: { startTime: number; downtimeEvents: Array<{ start: number; end: number; reason: string }> } = {
    startTime: Date.now(),
    downtimeEvents: [],
  };
  private logger = createComponentLogger('production-monitor');

  constructor(
    systemMonitor: SystemMonitor,
    metricsCollector: PerformanceMetricsCollector,
    alertManager: AlertManager,
    config: Partial<ProductionMonitoringConfig> = {}
  ) {
    super();
    this.systemMonitor = systemMonitor;
    this.metricsCollector = metricsCollector;
    this.alertManager = alertManager;
    this.config = { ...DEFAULT_PRODUCTION_MONITORING_CONFIG, ...config };

    this.initialize();
  }

  // =============================================================================
  // Initialization Methods
  // =============================================================================

  /**
   * Initialize the production monitor
   */
  private initialize(): void {
    if (!this.config.enableProductionMonitoring) {
      this.logger.info('Production monitoring disabled');
      return;
    }

    // Setup event listeners
    this.setupEventListeners();

    // Start periodic monitoring
    this.startPeriodicMonitoring();

    // Start compliance reporting
    if (this.config.enableComplianceReporting) {
      this.startComplianceReporting();
    }

    // Start capacity planning
    if (this.config.enableCapacityPlanning) {
      this.startCapacityPlanning();
    }

    this.logger.info('Production Monitor initialized', {
      config: this.config,
      logAggregation: this.config.logAggregation.enableLogAggregation,
      errorTracking: this.config.errorTracking.enableErrorTracking,
      slaTracking: this.config.slaTracking.enableSLATracking,
    });
  }

  /**
   * Setup event listeners
   */
  private setupEventListeners(): void {
    // Listen to system monitor events
    this.systemMonitor.on('metrics-collected', (metrics) => {
      this.processSystemMetrics(metrics);
    });

    this.systemMonitor.on('alert-created', (alert) => {
      this.processSystemAlert(alert);
    });

    this.systemMonitor.on('health-score-updated', (healthData) => {
      this.processHealthData(healthData);
    });

    // Listen to metrics collector events
    this.metricsCollector.on('metric-recorded', (metric) => {
      this.processPerformanceMetric(metric);
    });

    this.metricsCollector.on('metrics-aggregated', (aggregated) => {
      this.processAggregatedMetrics(aggregated);
    });

    // Listen to alert manager events
    this.alertManager.on('alert-created', (alert) => {
      this.processAlert(alert);
    });

    this.alertManager.on('alert-resolved', (alert) => {
      this.processAlertResolution(alert);
    });
  }

  /**
   * Start periodic monitoring
   */
  private startPeriodicMonitoring(): void {
    // Real-time monitoring (1 minute intervals)
    setInterval(() => {
      this.generateProductionMetrics();
    }, this.config.slaTracking.monitoringIntervals.realTime);

    // Hourly monitoring
    setInterval(() => {
      this.generateHourlyReport();
    }, this.config.slaTracking.monitoringIntervals.hourly);

    // Daily monitoring
    setInterval(() => {
      this.generateDailyReport();
    }, this.config.slaTracking.monitoringIntervals.daily);

    // Weekly monitoring
    setInterval(() => {
      this.generateWeeklyReport();
    }, this.config.slaTracking.monitoringIntervals.weekly);
  }

  /**
   * Start compliance reporting
   */
  private startComplianceReporting(): void {
    // Daily compliance checks
    setInterval(() => {
      this.generateComplianceReport('daily');
    }, this.config.slaTracking.monitoringIntervals.daily);

    // Weekly compliance checks
    setInterval(() => {
      this.generateComplianceReport('weekly');
    }, this.config.slaTracking.monitoringIntervals.weekly);
  }

  /**
   * Start capacity planning
   */
  private startCapacityPlanning(): void {
    // Hourly capacity analysis
    setInterval(() => {
      this.analyzeCapacity();
    }, this.config.slaTracking.monitoringIntervals.hourly);

    // Daily capacity forecast
    setInterval(() => {
      this.forecastCapacity();
    }, this.config.slaTracking.monitoringIntervals.daily);
  }

  // =============================================================================
  // Log Aggregation Methods
 // =============================================================================

  /**
   * Add log entry
   */
  public addLogEntry(entry: Omit<LogEntry, 'timestamp'>): void {
    if (!this.config.logAggregation.enableLogAggregation) {
      return;
    }

    const logEntry: LogEntry = {
      timestamp: Date.now(),
      ...entry,
    };

    // Apply log level filter
    if (this.config.logAggregation.logLevelFilter.includes(logEntry.level)) {
      this.logs.push(logEntry);

      // Log size limit
      if (this.logs.length > this.config.logAggregation.maxLogSize) {
        this.logs = this.logs.slice(-Math.floor(this.config.logAggregation.maxLogSize * 0.8));
      }

      // Analyze logs if enabled
      if (this.config.logAggregation.enableLogAnalysis) {
        this.analyzeLogEntry(logEntry);
      }

      // Emit log event
      this.emit('log-entry', logEntry);
    }
  }

  /**
   * Analyze log entry for patterns
   */
  private analyzeLogEntry(entry: LogEntry): void {
    const message = entry.message.toLowerCase();

    for (const [pattern, config] of Object.entries(this.config.logAggregation.errorPatterns)) {
      const regex = new RegExp(pattern, 'i');
      if (regex.test(message)) {
        // Create alert if configured
        if (config.alert) {
          this.createAlertFromLogPattern(entry, pattern, config.severity);
        }
      }
    }

    // Track error rate
    if (entry.level === 'error' || entry.level === 'fatal') {
      this.trackErrorRate(entry);
    }
  }

  /**
   * Create alert from log pattern
   */
  private createAlertFromLogPattern(entry: LogEntry, pattern: string, severity: string): void {
    const alert = {
      id: `log-alert-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
      severity: severity as Alert['severity'],
      component: entry.component,
      message: `Log pattern detected: ${pattern}`,
      timestamp: entry.timestamp,
      resolved: false,
      metadata: {
        pattern,
        logEntry: entry,
        message: entry.message,
      },
    };

    this.alertManager.createAlert(alert as any);
    this.logger.warn('Log pattern alert created', {
      pattern,
      severity,
      component: entry.component,
    });
  }

  /**
   * Track error rate
   */
  private trackErrorRate(entry: LogEntry): void {
    const now = Date.now();
    const windowStart = Math.floor(now / this.config.errorTracking.errorAggregationWindow) * this.config.errorTracking.errorAggregationWindow;
    const key = `${entry.component}_${windowStart}`;

    let tracker = this.errorRateTracker.get(key);
    if (!tracker) {
      tracker = { count: 0, windowStart, firstError: now };
      this.errorRateTracker.set(key, tracker);
    }

    tracker.count++;

    // Check if error rate exceeds threshold
    if (tracker.count > this.config.errorTracking.maxErrorsPerMinute) {
      this.createErrorRateAlert(entry, tracker.count);
    }
  }

  /**
   * Create error rate alert
   */
  private createErrorRateAlert(entry: LogEntry, errorCount: number): void {
    const alert = {
      id: `error-rate-alert-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
      severity: 'high',
      component: entry.component,
      message: `High error rate detected: ${errorCount} errors per window`,
      timestamp: entry.timestamp,
      resolved: false,
      metadata: {
        errorCount,
        component: entry.component,
        windowStart: Date.now(),
      },
    };

    this.alertManager.createAlert(alert as any);
    this.logger.warn('Error rate alert created', {
      component: entry.component,
      errorCount,
    });
  }

  // =============================================================================
  // Error Tracking Methods
 // =============================================================================

  /**
   * Add error event
   */
  public addErrorEvent(errorEvent: Omit<ErrorEvent, 'id' | 'timestamp'>): void {
    if (!this.config.errorTracking.enableErrorTracking) {
      return;
    }

    const fullErrorEvent: ErrorEvent = {
      id: `error-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
      timestamp: Date.now(),
      ...errorEvent,
    };

    this.errors.push(fullErrorEvent);

    // Map error severity
    const severity = this.mapErrorSeverity(fullErrorEvent.error.type);
    fullErrorEvent.severity = severity;

    // Create alert if configured
    if (this.config.errorTracking.enableErrorAlerts) {
      this.createErrorAlert(fullErrorEvent);
    }

    // Emit error event
    this.emit('error-event', fullErrorEvent);

    this.logger.error('Error event recorded', {
      errorId: fullErrorEvent.id,
      component: fullErrorEvent.component,
      severity: fullErrorEvent.severity,
      handled: fullErrorEvent.handled,
    });
  }

  /**
   * Map error severity
   */
  private mapErrorSeverity(errorType: string): 'critical' | 'high' | 'medium' | 'low' {
    return this.config.errorTracking.errorSeverityMapping[errorType] || 'medium';
  }

  /**
   * Create error alert
   */
  private createErrorAlert(errorEvent: ErrorEvent): void {
    const alert = {
      id: `error-alert-${errorEvent.id}`,
      severity: errorEvent.severity,
      component: errorEvent.component,
      message: `Error occurred: ${errorEvent.error.message}`,
      timestamp: errorEvent.timestamp,
      resolved: false,
      metadata: {
        errorId: errorEvent.id,
        errorType: errorEvent.error.type,
        error: errorEvent.error.message,
        handled: errorEvent.handled,
        context: errorEvent.context,
      },
    };

    this.alertManager.createAlert(alert as any);
    this.logger.warn('Error alert created', {
      errorId: errorEvent.id,
      component: errorEvent.component,
      severity: errorEvent.severity,
    });
  }

  // =============================================================================
  // SLA Tracking Methods
 // =============================================================================

  /**
   * Update SLA metrics
   */
  private updateSLAMetrics(metricType: string, achieved: number, target: number, incident?: boolean): void {
    const now = Date.now();
    const key = `${metricType}_${Math.floor(now / 86400000)}`; // Daily buckets

    let metrics = this.slaMetrics.get(key);
    if (!metrics) {
      metrics = [];
      this.slaMetrics.set(key, metrics);
    }

    // Calculate downtime for uptime SLAs
    let downtime = 0;
    if (metricType === 'uptime' && achieved < target) {
      const shortage = target - achieved;
      downtime = shortage * 86400000; // Convert to milliseconds
      this.recordDowntime(now, shortage * 86400000, 'SLA violation');
    }

    const slaMetrics: SLAMetrics = {
      target,
      achieved,
      incidents: incident ? 1 : 0,
      downtime,
      lastIncident: incident ? now : undefined,
      compliance: achieved >= target,
    };

    metrics.push(slaMetrics);

    // Keep only recent metrics
    if (metrics.length > 100) {
      metrics.slice(-100);
    }

    // Check for SLA violations
    if (achieved < target) {
      this.checkSLAViolation(metricType, achieved, target);
    }

    this.emit('sla-metrics-updated', { metricType, metrics: slaMetrics });
  }

  /**
   * Record downtime event
   */
  private recordDowntime(startTime: number, duration: number, reason: string): void {
    this.uptimeTracker.downtimeEvents.push({
      start: startTime,
      end: startTime + duration,
      reason,
    });
  }

  /**
   * Check for SLA violations
   */
  private checkSLAViolation(metricType: string, achieved: number, target: number): void {
    const deviation = Math.abs((achieved - target) / target) * 100;
    const threshold = this.config.slaTracking.alertThresholds.violationThreshold;

    if (deviation > threshold) {
      this.createSLAViolationAlert(metricType, achieved, target, deviation);
    }
  }

  /**
   * Create SLA violation alert
   */
  private createSLAViolationAlert(metricType: string, achieved: number, target: number, deviation: number): void {
    const alert = {
      id: `sla-violation-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
      severity: 'high',
      component: 'sla',
      message: `SLA violation: ${metricType} is ${achieved.toFixed(2)}%, target was ${target.toFixed(2)}%`,
      timestamp: Date.now(),
      resolved: false,
      metadata: {
        metricType,
        achieved,
        target,
        deviation,
        violationThreshold: this.config.slaTracking.alertThresholds.violationThreshold,
      },
    };

    this.alertManager.createAlert(alert as any);
    this.logger.warn('SLA violation alert created', {
      metricType,
      achieved,
      target,
      deviation,
    });
  }

  // =============================================================================
  * Production Metrics Generation
 // =============================================================================

  /**
   * Generate production metrics
   */
  private generateProductionMetrics(): void {
    const latestMetrics = this.systemMonitor.getLatestMetrics();
    const performanceStats = this.metricsCollector.getPerformanceStats();
    const alertSummary = this.alertManager.getAlertSummary();
    const logSummary = this.getLogSummary();

    const productionMetrics: ProductionMetrics = {
      timestamp: Date.now(),
      system: {
        uptime: process.uptime(),
        cpu: {
          usage: latestMetrics?.components.system.cpu.usage || 0,
          cores: latestMetrics?.components.system.cpu.cores || 0,
          load: latestMetrics?.components.system.cpu.loadAverage || [],
        },
        memory: {
          used: latestMetrics?.components.system.memory.used || 0,
          total: latestMetrics?.components.system.memory.total || 0,
          percentage: latestMetrics?.components.system.memory.usagePercentage || 0,
        },
        disk: {
          used: latestMetrics?.components.system.disk.used || 0,
          total: latestMetrics?.components.system.disk.total || 0,
          percentage: latestMetrics?.components.system.disk.usagePercentage || 0,
        },
      },
      application: {
        requests: {
          total: performanceStats.metricsCount,
          successful: performanceStats.metricsCount - Math.floor(performanceStats.metricsCount * performanceStats.errorRate),
          failed: Math.floor(performanceStats.metricsCount * performanceStats.errorRate),
          rate: performanceStats.errorRate,
        },
        responseTime: {
          average: performanceStats.averageDuration,
          p95: performanceStats.maxDuration * 0.95,
          p99: performanceStats.maxDuration,
        },
        errorRate: performanceStats.errorRate,
        throughput: {
          jobsPerSecond: performanceStats.errorRate * 100,
          messagesPerSecond: performanceStats.errorRate * 50,
        },
      },
      sla: {
        uptime: this.calculateSLAMetrics('uptime', this.config.slaTracking.slaTargets.systemUptime),
        errorRate: this.calculateSLAMetrics('errorRate', this.config.slaTracking.slaTargets.errorRate),
        responseTime: this.calculateSLAMetrics('responseTime', this.config.slaTracking.slaTargets.responseTime),
      },
      alerts: {
        total: alertSummary.totalAlerts,
        critical: alertSummary.alertsBySeverity.critical,
        high: alertSummary.alertsBySeverity.high,
        medium: alertSummary.alertsBySeverity.medium,
        low: alertSummary.alertsBySeverity.low,
        resolved: alertSummary.resolvedAlerts,
        pending: alertSummary.activeAlerts,
      },
      logs: {
        total: logSummary.total,
        errors: logSummary.errors,
        warnings: logSummary.warnings,
        info: logSummary.info,
        debug: logSummary.debug,
        errorRate: logSummary.errorRate,
      },
    };

    this.emit('production-metrics', productionMetrics);

    // Update SLA metrics
    this.updateSLAMetrics('uptime', (100 - (this.uptimeTracker.downtimeEvents.reduce((total, event) => total + (event.end - event.start), 0) / (Date.now() - this.uptimeTracker.startTime) * 100)), this.config.slaTracking.slaTargets.systemUptime);
    this.updateSLAMetrics('errorRate', productionMetrics.application.errorRate * 100, this.config.slaTracking.slaTargets.errorRate);
    this.updateSLAMetrics('responseTime', productionMetrics.application.responseTime.average, this.config.slaTracking.slaTargets.responseTime);
  }

  /**
   * Calculate SLA metrics
   */
  private calculateSLAMetrics(metricType: string, target: number): SLAMetrics {
    const now = Date.now();
    const recentMetrics = this.slaMetrics.get(`${metricType}_${Math.floor(now / 86400000)}`) || [];

    const latest = recentMetrics[recentMetrics.length - 1];
    if (!latest) {
      return {
        target,
        achieved: 0,
        incidents: 0,
        downtime: 0,
        compliance: false,
      };
    }

    return {
      ...latest,
      target,
    };
  }

  // =============================================================================
  * Compliance and Capacity Planning
 // =============================================================================

  /**
   * Generate compliance report
   */
  private generateComplianceReport(period: 'hourly' | 'daily' | 'weekly' | 'monthly'): void {
    const report: ComplianceReport = {
      timestamp: Date.now(),
      period,
      compliance: {
        overall: true,
        components: {},
      },
      violations: {
        critical: 0,
        high: 0,
        medium: 0,
        low: 0,
      },
      recommendations: [],
      score: 100,
    };

    // Calculate component compliance scores
    const components = ['system', 'redis', 'database', 'queues', 'workers'];
    for (const component of components) {
      const score = this.calculateComponentComplianceScore(component);
      report.compliance.components[component] = {
        passed: Math.floor(score * 10),
        failed: 10 - Math.floor(score * 10),
        score,
      };

      if (score < 0.8) {
        report.violations.critical++;
        report.recommendations.push(`Address critical issues in ${component}`);
      } else if (score < 0.9) {
        report.violations.high++;
        report.recommendations.push(`Improve ${component} reliability`);
      }
    }

    // Calculate overall compliance score
    const avgScore = Object.values(report.compliance.components).reduce((sum, comp) => sum + comp.score, 0) / components.length;
    report.score = Math.round(avgScore * 100);
    report.compliance.overall = avgScore >= 0.9;

    this.complianceReports.push(report);
    this.emit('compliance-report', report);

    this.logger.info('Compliance report generated', {
      period,
      overallScore: report.score,
      violations: report.violations,
    });
  }

  /**
   * Calculate component compliance score
   */
  private calculateComponentComplianceScore(component: string): number {
    const metrics = this.systemMonitor.getLatestMetrics();
    if (!metrics) return 0;

    switch (component) {
      case 'system':
        return Math.max(0, 1 - (metrics.components.system.memory.usagePercentage / 100));
      case 'redis':
        return metrics.components.redis.connected ? 1 : 0;
      case 'database':
        return metrics.components.database.connected ? 1 : 0;
      case 'queues':
        const queues = Object.values(metrics.components.queues.queues);
        const healthyQueues = queues.filter(q => q.depth < 1000 && q.errorRate < 0.1);
        return queues.length > 0 ? healthyQueues.length / queues.length : 1;
      case 'workers':
        return metrics.components.workers.totalWorkers > 0 ? metrics.components.workers.activeWorkers / metrics.components.workers.totalWorkers : 1;
      default:
        return 1;
    }
  }

  /**
   * Analyze capacity
   */
  private analyzeCapacity(): void {
    const analysis: CapacityPlanningData = {
      timestamp: Date.now(),
      currentLoad: {
        cpu: this.getCurrentCPULoad(),
        memory: this.getCurrentMemoryLoad(),
        disk: this.getCurrentDiskLoad(),
        network: this.getCurrentNetworkLoad(),
      },
      projectedLoad: {
        nextHour: this.projectLoad(1),
        nextDay: this.projectLoad(24),
        nextWeek: this.projectLoad(168),
      },
      recommendations: this.generateCapacityRecommendations(),
      capacityMetrics: this.calculateCapacityMetrics(),
    };

    this.capacityData.push(analysis);
    this.emit('capacity-analysis', analysis);

    this.logger.info('Capacity analysis completed', {
      currentCPU: analysis.currentLoad.cpu,
      currentMemory: analysis.currentLoad.memory,
      projectedNextHour: analysis.projectedLoad.nextHour,
    });
  }

  /**
   * Forecast capacity
   */
  private forecastCapacity(): void {
    const currentLoad = this.getCurrentLoad();
    const forecast = this.generateCapacityForecast();

    this.emit('capacity-forecast', {
      timestamp: Date.now(),
      currentLoad,
      forecast,
    });
  }

  /**
   * Get current CPU load
   */
  private getCurrentCPULoad(): number {
    const metrics = this.systemMonitor.getLatestMetrics();
    return metrics?.components.system.cpu.usage || 0;
  }

  /**
   * Get current memory load
   */
  private getCurrentMemoryLoad(): number {
    const metrics = this.systemMonitor.getLatestMetrics();
    return metrics?.components.system.memory.usagePercentage || 0;
  }

  /**
   * Get current disk load
   */
  private getCurrentDiskLoad(): number {
    const metrics = this.systemMonitor.getLatestMetrics();
    return metrics?.components.system.disk.usagePercentage || 0;
  }

  /**
   * Get current network load
   */
  private getCurrentNetworkLoad(): number {
    const metrics = this.systemMonitor.getLatestMetrics();
    return metrics?.components.system.network.bytesIn / (1024 * 1024 * 1024) || 0; // GB/s
  }

  /**
   * Get current load average
   */
  private getCurrentLoad(): number {
    return (this.getCurrentCPULoad() + this.getCurrentMemoryLoad() + this.getCurrentDiskLoad()) / 3;
  }

  /**
   * Project load
   */
  private projectLoad(hours: number): number {
    const currentLoad = this.getCurrentLoad();
    // Simple linear projection with seasonal variation
    const growthRate = 0.05; // 5% growth per hour
    const seasonalFactor = Math.sin((Date.now() / 86400000) * 2 * Math.PI) * 0.1;

    return currentLoad * Math.pow(1 + growthRate, hours) * (1 + seasonalFactor);
  }

  /**
   * Generate capacity recommendations
   */
  private generateCapacityRecommendations(): CapacityPlanningData['recommendations'] {
    const recommendations: string[] = [];
    const currentLoad = this.getCurrentLoad();

    if (currentLoad > 80) {
      recommendations.push({
        scaling: 'vertical',
        resource: 'CPU',
        timeline: 'immediate',
        impact: 'high',
      });
    } else if (currentLoad > 60) {
      recommendations.push({
        scaling: 'horizontal',
        resource: 'instances',
        timeline: '24 hours',
        impact: 'medium',
      });
    }

    const memoryLoad = this.getCurrentMemoryLoad();
    if (memoryLoad > 85) {
      recommendations.push({
        scaling: 'vertical',
        resource: 'memory',
        timeline: 'immediate',
        impact: 'high',
      });
    }

    return recommendations;
  }

  /**
   * Calculate capacity metrics
   */
  private calculateCapacityMetrics(): CapacityPlanningData['capacityMetrics'] {
    const currentLoad = this.getCurrentLoad();
    const projectedLoad = this.projectLoad(24); // Next day projection
    const currentCapacity = 100; // Assume 100% capacity
    const utilization = currentLoad;
    const available = currentCapacity - utilization;

    return {
      currentCapacity,
      projectedCapacity: projectedLoad,
      utilization,
      available,
    };
  }

  // =============================================================================
  * Reporting Methods
 // =============================================================================

  /**
   * Generate hourly report
   */
  private generateHourlyReport(): void {
    const hourlyMetrics = this.getProductionMetricsByPeriod('hour');
    const report = {
      type: 'hourly',
      timestamp: Date.now(),
      metrics: hourlyMetrics,
      summary: this.generateSummary(hourlyMetrics),
    };

    this.emit('hourly-report', report);
  }

  /**
   * Generate daily report
   */
  private generateDailyReport(): void {
    const dailyMetrics = this.getProductionMetricsByPeriod('day');
    const report = {
      type: 'daily',
      timestamp: Date.now(),
      metrics: dailyMetrics,
      summary: this.generateSummary(dailyMetrics),
      compliance: this.getLatestComplianceReport('daily'),
    };

    this.emit('daily-report', report);
  }

  /**
   * Generate weekly report
   */
  private generateWeeklyReport(): void {
    const weeklyMetrics = this.getProductionMetricsByPeriod('week');
    const report = {
      type: 'weekly',
      timestamp: Date.now(),
      metrics: weeklyMetrics,
      summary: this.generateSummary(weeklyMetrics),
      compliance: this.getLatestComplianceReport('weekly'),
      capacity: this.getLatestCapacityData(),
    };

    this.emit('weekly-report', report);
  }

  /**
   * Get production metrics by period
   */
  private getProductionMetricsByPeriod(period: 'hour' | 'day' | 'week'): ProductionMetrics[] {
    const now = Date.now();
    const cutoff = period === 'hour' ? now - 3600000 : period === 'day' ? now - 86400000 : now - 604800000;

    // This would get metrics from the appropriate time window
    // For now, return empty array
    return [];
  }

  /**
   * Generate summary from metrics
   */
  private generateSummary(metrics: ProductionMetrics[]): any {
    if (metrics.length === 0) return null;

    const uptime = metrics.reduce((sum, m) => sum + m.system.uptime, 0) / metrics.length;
    const errorRate = metrics.reduce((sum, m) => sum + m.application.errorRate, 0) / metrics.length;
    const responseTime = metrics.reduce((sum, m) => sum + m.application.responseTime.average, 0) / metrics.length;

    return {
      uptime: uptime / 3600, // Convert to hours
      errorRate: errorRate * 100,
      responseTime,
      totalAlerts: metrics.reduce((sum, m) => sum + m.alerts.total, 0),
    };
  }

  /**
   * Get latest compliance report
   */
  private getLatestComplianceReport(period: 'daily' | 'weekly'): ComplianceReport | null {
    return this.complianceReports
      .filter(report => report.period === period)
      .sort((a, b) => b.timestamp - a.timestamp)[0] || null;
  }

  /**
   * Get latest capacity data
   */
  private getLatestCapacityData(): CapacityPlanningData | null {
    return this.capacityData.length > 0 ? this.capacityData[this.capacityData.length - 1] : null;
  }

  // =============================================================================
  * Cleanup Methods
 // =============================================================================

  /**
   * Cleanup old logs
   */
  private cleanupOldLogs(): void {
    const cutoffTime = Date.now() - this.config.logAggregation.logRetentionPeriod;
    this.logs = this.logs.filter(log => log.timestamp > cutoffTime);

    // Clean up old errors
    this.errors = this.errors.filter(error => error.timestamp > cutoffTime);

    // Clean up old SLA metrics
    const now = Date.now();
    for (const [key, metrics] of this.slaMetrics.entries()) {
      if (parseInt(key.split('_')[1]) < (now - 604800000)) { // Older than 1 week
        this.slaMetrics.delete(key);
      }
    }

    this.logger.debug('Old data cleaned up', {
      remainingLogs: this.logs.length,
      remainingErrors: this.errors.length,
      remainingSLAMetrics: this.slaMetrics.size,
    });
  }

  /**
   * Get log summary
   */
  private getLogSummary(): { total: number; errors: number; warnings: number; info: number; debug: number; errorRate: number } {
    const total = this.logs.length;
    const errors = this.logs.filter(log => log.level === 'error' || log.level === 'fatal').length;
    const warnings = this.logs.filter(log => log.level === 'warn').length;
    const info = this.logs.filter(log => log.level === 'info').length;
    const debug = this.logs.filter(log => log.level === 'debug').length;
    const errorRate = total > 0 ? errors / total : 0;

    return { total, errors, warnings, info, debug, errorRate };
  }

  // =============================================================================
  * Event Processing Methods
 // =============================================================================

  /**
   * Process system metrics
   */
  private processSystemMetrics(metrics: any): void {
    this.emit('system-metrics-processed', metrics);
  }

  /**
   * Process system alert
   */
  private processSystemAlert(alert: Alert): void {
    this.emit('system-alert-processed', alert);
  }

  /**
   * Process health data
   */
  private processHealthData(healthData: any): void {
    this.emit('health-data-processed', healthData);
  }

  /**
   * Process performance metric
   */
  private processPerformanceMetric(metric: any): void {
    this.emit('performance-metric-processed', metric);
  }

  /**
   * Process aggregated metrics
   */
  private processAggregatedMetrics(aggregated: any): void {
    this.emit('aggregated-metrics-processed', aggregated);
  }

  /**
   * Process alert
   */
  private processAlert(alert: any): void {
    this.emit('alert-processed', alert);
  }

  /**
   * Process alert resolution
   */
  private processAlertResolution(alert: any): void {
    this.emit('alert-resolution-processed', alert);
  }

  // =============================================================================
  * Public Methods
 // =============================================================================

  /**
   * Get production metrics
   */
  public getProductionMetrics(): ProductionMetrics | null {
    // This would get the latest production metrics
    // For now, return null
    return null;
  }

  /**
   * Get compliance reports
   */
  public getComplianceReports(limit = 10): ComplianceReport[] {
    return this.complianceReports.slice(-limit);
  }

  /**
   * Get capacity data
   */
  public getCapacityData(limit = 10): CapacityPlanningData[] {
    return this.capacityData.slice(-limit);
  }

  /**
   * Get logs
   */
  public getLogs(limit = 100, level?: string, component?: string): LogEntry[] {
    let filteredLogs = this.logs.slice(-limit);

    if (level) {
      filteredLogs = filteredLogs.filter(log => log.level === level);
    }

    if (component) {
      filteredLogs = filteredLogs.filter(log => log.component === component);
    }

    return filteredLogs;
  }

  /**
   * Get errors
   */
  public getErrors(limit = 100, component?: string, handled?: boolean): ErrorEvent[] {
    let filteredErrors = this.errors.slice(-limit);

    if (component) {
      filteredErrors = filteredErrors.filter(error => error.component === component);
    }

    if (handled !== undefined) {
      filteredErrors = filteredErrors.filter(error => error.handled === handled);
    }

    return filteredErrors;
  }

  /**
   * Export production monitoring data
   */
  public exportData(format: 'json' | 'csv' = 'json'): string {
    const data = {
      logs: this.logs,
      errors: this.errors,
      complianceReports: this.complianceReports,
      capacityData: this.capacityData,
      slaMetrics: Object.fromEntries(this.slaMetrics),
      config: this.config,
      timestamp: Date.now(),
    };

    if (format === 'csv') {
      return this.exportToCSV();
    }

    return JSON.stringify(data, null, 2);
  }

  /**
   * Export to CSV
   */
  private exportToCSV(): string {
    const headers = [
      'timestamp',
      'level',
      'component',
      'message',
      'operation',
      'jobId',
    ];

    const rows = this.logs.map(log => [
      log.timestamp,
      log.level,
      log.component,
      log.message,
      log.operation || '',
      log.jobId || '',
    ]);

    return [headers, ...rows].map(row => row.join(',')).join('\n');
  }

  /**
   * Cleanup all resources
   */
  public cleanup(): void {
    this.logs = [];
    this.errors = [];
    this.slaMetrics.clear();
    this.complianceReports = [];
    this.capacityData = [];
    this.errorRateTracker.clear();

    this.logger.info('Production Monitor cleaned up');
  }
}

// =============================================================================
// Export
// =============================================================================

export { ProductionMonitor as default };
export type {
  LogEntry,
  ErrorEvent,
  SLAMetrics,
  LogAggregationConfig,
  ErrorTrackingConfig,
  SLATrackingConfig,
  ProductionMonitoringConfig,
  ProductionMetrics,
  ComplianceReport,
  CapacityPlanningData,
};
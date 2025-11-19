/**
 * Comprehensive Monitoring Service
 * Central service that integrates all monitoring components
 * Provides unified monitoring, alerting, and production capabilities
 */

import { EventEmitter } from 'events';
import { logger, createComponentLogger } from '../utils/logger';
import { SystemMonitor } from './system-monitor';
import { AlertManager } from './alert-manager';
import { PerformanceMetricsCollector } from './metrics-collector';
import { ProductionMonitor } from './production-monitor';
import type { Redis } from 'ioredis';
import type { Pool } from 'pg';
import type { Queue, Worker } from 'bullmq';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface MonitoringServiceConfig {
  enableMonitoring: boolean;
  enableSystemMonitoring: boolean;
  enableAlerting: boolean;
  enablePerformanceMetrics: boolean;
  enableProductionMonitoring: boolean;
  enableHealthEndpoints: boolean;
  systemMonitor: {
    enableMetrics: boolean;
    enableAlerts: boolean;
    alertThresholds: {
      errorRate: number;
      queueDepth: number;
      processingDelay: number;
      cpuUsage: number;
      memoryUsage: number;
      diskUsage: number;
      redisLatency: number;
      databaseLatency: number;
    };
  };
  alertManager: {
    enableAlerts: boolean;
    channels: any[];
    rules: any[];
    defaultChannels: string[];
    escalationEnabled: boolean;
  };
  metricsCollector: {
    enableMetrics: boolean;
    retentionPeriod: number;
    aggregationInterval: number;
    slowOperationThreshold: number;
    errorRateThreshold: number;
    samplingRate: number;
  };
  productionMonitor: {
    enableProductionMonitoring: boolean;
    enableLogAggregation: boolean;
    enableErrorTracking: boolean;
    enableSLATracking: boolean;
    enableComplianceReporting: boolean;
    enableCapacityPlanning: boolean;
  };
  healthService: {
    enableHealthEndpoints: boolean;
    healthCheckTimeout: number;
    readTimeout: number;
    writeTimeout: number;
    gracefulShutdownTimeout: number;
    enableCORS: boolean;
  };
}

export interface MonitoringStatus {
  status: 'running' | 'stopped' | 'error';
  components: {
    systemMonitor: boolean;
    alertManager: boolean;
    metricsCollector: boolean;
    productionMonitor: boolean;
    healthService: boolean;
  };
  uptime: number;
  metrics: {
    totalCollected: number;
    alertsTotal: number;
    alertsActive: number;
    errorsTotal: number;
    logsTotal: number;
  };
  lastError?: string;
}

export interface DashboardData {
  timestamp: number;
  health: {
    overall: 'healthy' | 'warning' | 'critical';
    score: number;
    components: Record<string, number>;
    issues: string[];
  };
  alerts: {
    active: number;
    critical: number;
    high: number;
    medium: number;
    low: number;
    recent: any[];
  };
  performance: {
    throughput: {
      jobsPerSecond: number;
      messagesPerSecond: number;
    };
    latency: {
      average: number;
      p95: number;
      p99: number;
    };
    errorRate: number;
    resourceUsage: {
      cpu: number;
      memory: number;
      disk: number;
    };
  };
  sla: {
    uptime: number;
    errorRate: number;
    responseTime: number;
    compliance: boolean;
  };
  logs: {
    total: number;
    errors: number;
    warnings: number;
    info: number;
    debug: number;
    errorRate: number;
  };
  capacity: {
    currentLoad: number;
    projectedLoad: number;
    availableCapacity: number;
    recommendations: string[];
  };
}

// =============================================================================
// Constants and Configuration
// =============================================================================

const DEFAULT_MONITORING_SERVICE_CONFIG: MonitoringServiceConfig = {
  enableMonitoring: true,
  enableSystemMonitoring: true,
  enableAlerting: true,
  enablePerformanceMetrics: true, // Fixed: remove boolean type annotation
  enableProductionMonitoring: true,
  enableHealthEndpoints: true,
  systemMonitor: {
    enableMetrics: true,
    enableAlerts: true,
    alertThresholds: {
      errorRate: 5.0,
      queueDepth: 1000,
      processingDelay: 10,
      cpuUsage: 90,
      memoryUsage: 85,
      diskUsage: 90,
      redisLatency: 100,
      databaseLatency: 1000,
    },
  },
  alertManager: {
    enableAlerts: true,
    channels: [
      {
        id: 'console',
        name: 'Console Logging',
        type: 'console',
        config: {},
        enabled: true,
        rateLimit: { maxPerHour: 1000, remaining: 1000, resetTime: Date.now() + 3600000 },
      },
    ],
    rules: [],
    defaultChannels: ['console'],
    escalationEnabled: true,
  },
  metricsCollector: {
    enableMetrics: true,
    retentionPeriod: 86400000,
    aggregationInterval: 60000,
    slowOperationThreshold: 1000,
    errorRateThreshold: 0.05,
    samplingRate: 1.0,
  },
  productionMonitor: {
    enableProductionMonitoring: true,
    enableLogAggregation: true,
    enableErrorTracking: true,
    enableSLATracking: true,
    enableComplianceReporting: true,
    enableCapacityPlanning: true,
  },
  healthService: {
    enableHealthEndpoints: true,
    healthCheckTimeout: 5000,
    readTimeout: 10000,
    writeTimeout: 10000,
    gracefulShutdownTimeout: 30000,
    enableCORS: true,
  },
};

// =============================================================================
// Monitoring Service Class
// =============================================================================

export class MonitoringService extends EventEmitter {
  private config: MonitoringServiceConfig;
  private systemMonitor: SystemMonitor | null = null;
  private alertManager: AlertManager | null = null;
  private metricsCollector: PerformanceMetricsCollector | null = null;
  private productionMonitor: ProductionMonitor | null = null;
  private isRunning = false;
  private startTime = 0;
  private logger = createComponentLogger('monitoring-service');
  private dependencies: {
    redis: Redis | null;
    database: Pool | null;
    queues: Queue[];
    workers: Worker[];
  } = {
    redis: null,
    database: null,
    queues: [],
    workers: [],
  };

  constructor(config: Partial<MonitoringServiceConfig> = {}) {
    super();
    this.config = { ...DEFAULT_MONITORING_SERVICE_CONFIG, ...config };
    this.startTime = Date.now();
  }

  // =============================================================================
  // Initialization Methods
 // =============================================================================

  /**
   * Initialize the monitoring service with dependencies
   */
  public initialize(
    redis: Redis,
    database: Pool,
    queues: Queue[],
    workers: Worker[]
  ): void {
    if (!this.config.enableMonitoring) {
      this.logger.info('Monitoring service disabled');
      return;
    }

    // Store dependencies
    this.dependencies.redis = redis;
    this.dependencies.database = database;
    this.dependencies.queues = queues;
    this.dependencies.workers = workers;

    // Initialize components
    this.initializeComponents();

    this.logger.info('Monitoring Service initialized', {
      config: this.config,
      queues: queues.length,
      workers: workers.length,
    });
  }

  /**
   * Initialize monitoring components
   */
  private initializeComponents(): void {
    try {
      // Initialize System Monitor
      if (this.config.enableSystemMonitoring) {
        this.systemMonitor = new SystemMonitor(this.config.systemMonitor);
        this.systemMonitor.initialize(
          this.dependencies.redis!,
          this.dependencies.database!,
          this.dependencies.queues,
          this.dependencies.workers
        );
      }

      // Initialize Alert Manager
      if (this.config.enableAlerting) {
        this.alertManager = new AlertManager(this.systemMonitor!, this.config.alertManager);
      }

      // Initialize Metrics Collector
      if (this.config.enablePerformanceMetrics) {
        this.metricsCollector = new PerformanceMetricsCollector(this.config.metricsCollector);
        this.metricsCollector.initialize(
          this.dependencies.redis!,
          this.dependencies.database!,
          this.dependencies.queues,
          this.dependencies.workers
        );
      }

      // Initialize Production Monitor
      if (this.config.enableProductionMonitoring) {
        this.productionMonitor = new ProductionMonitor(
          this.systemMonitor!,
          this.metricsCollector!,
          this.alertManager!,
          this.config.productionMonitor
        );
      }

      // Setup cross-component communication
      this.setupComponentCommunication();

      this.logger.info('All monitoring components initialized');

    } catch (error) {
      this.logger.error('Failed to initialize monitoring components', error as Error);
      throw error;
    }
  }

  /**
   * Setup communication between components
   */
  private setupComponentCommunication(): void {
    if (!this.systemMonitor || !this.alertManager || !this.metricsCollector || !this.productionMonitor) {
      return;
    }

    // System Monitor emits events that others listen to
    this.systemMonitor.on('metrics-collected', (metrics) => {
      (this.productionMonitor as any)?.processSystemMetrics?.(metrics);
      this.emit('metrics-collected', metrics);
    });

    this.systemMonitor.on('alert-created', (alert) => {
      (this.alertManager as any)?.handleSystemMonitorAlert?.(alert);
      this.emit('alert-created', alert);
    });

    // Metrics Collector emits events
    this.metricsCollector.on('metric-recorded', (metric) => {
      (this.productionMonitor as any)?.processPerformanceMetric?.(metric);
      this.emit('metric-recorded', metric);
    });

    this.metricsCollector.on('metrics-aggregated', (aggregated) => {
      (this.productionMonitor as any)?.processAggregatedMetrics(aggregated);
      this.emit('metrics-aggregated', aggregated);
    });

    // Alert Manager emits events
    this.alertManager.on('alert-created', (alert) => {
      (this.productionMonitor as any)?.processAlert(alert);
      this.emit('alert-created', alert);
    });

    this.alertManager.on('alert-resolved', (alert) => {
      (this.productionMonitor as any)?.processAlertResolution(alert);
      this.emit('alert-resolved', alert);
    });

    this.logger.info('Component communication setup completed');
  }

  // =============================================================================
  // Service Control Methods
  // =============================================================================

  /**
   * Start the monitoring service
   */
  public start(): void {
    if (this.isRunning) {
      this.logger.warn('Monitoring service is already running');
      return;
    }

    if (!this.config.enableMonitoring) {
      this.logger.warn('Monitoring service is disabled');
      return;
    }

    try {
      // Start all components
      if (this.systemMonitor) {
        this.systemMonitor.start();
        this.logger.debug('System Monitor started');
      }

      if (this.alertManager) {
        // Alert manager starts automatically with system monitor
        this.logger.debug('Alert Manager initialized');
      }

      if (this.metricsCollector) {
        this.logger.debug('Metrics Collector initialized');
      }

      if (this.productionMonitor) {
        this.logger.debug('Production Monitor initialized');
      }

      this.isRunning = true;
      this.emit('started');

      this.logger.info('Monitoring Service started successfully');

    } catch (error) {
      this.logger.error('Failed to start monitoring service', error as Error);
      this.isRunning = false;
      throw error;
    }
  }

  /**
   * Stop the monitoring service
   */
  public stop(): void {
    if (!this.isRunning) {
      return;
    }

    this.logger.info('Stopping Monitoring Service');

    try {
      // Stop all components
      if (this.systemMonitor) {
        this.systemMonitor.stop();
        this.logger.debug('System Monitor stopped');
      }

      if (this.alertManager) {
        this.alertManager.cleanup();
        this.logger.debug('Alert Manager cleaned up');
      }

      if (this.metricsCollector) {
        this.metricsCollector.cleanup();
        this.logger.debug('Metrics Collector cleaned up');
      }

      if (this.productionMonitor) {
        this.productionMonitor.cleanup();
        this.logger.debug('Production Monitor cleaned up');
      }

      this.isRunning = false;
      this.emit('stopped');

      this.logger.info('Monitoring Service stopped successfully');

    } catch (error) {
      this.logger.error('Error stopping monitoring service', error as Error);
      throw error;
    }
  }

  /**
   * Restart the monitoring service
   */
  public async restart(): Promise<void> {
    this.logger.info('Restarting Monitoring Service');
    this.stop();
    await new Promise(resolve => setTimeout(resolve, 1000)); // Brief pause
    this.start();
  }

  // =============================================================================
  // Status and Monitoring Methods
  // =============================================================================

  /**
   * Get service status
   */
  public getStatus(): MonitoringStatus {
    const uptime = Date.now() - this.startTime;
    const components = {
      systemMonitor: !!this.systemMonitor,
      alertManager: !!this.alertManager,
      metricsCollector: !!this.metricsCollector,
      productionMonitor: !!this.productionMonitor,
      healthService: false, // Would be set if health service is enabled
    };

    return {
      status: this.isRunning ? 'running' : 'stopped',
      components,
      uptime,
      metrics: {
        totalCollected: this.metricsCollector?.getMetricsCount() || 0,
        alertsTotal: this.alertManager?.getAlertSummary().totalAlerts || 0,
        alertsActive: this.alertManager?.getActiveAlerts().length || 0,
        errorsTotal: this.productionMonitor?.getErrors().length || 0,
        logsTotal: this.productionMonitor?.getLogs().length || 0,
      },
      lastError: undefined,
    };
  }

  /**
   * Get dashboard data
   */
  public getDashboardData(): DashboardData | null {
    if (!this.isRunning || !this.systemMonitor || !this.alertManager || !this.metricsCollector || !this.productionMonitor) {
      return null;
    }

    const healthSummary = this.systemMonitor.getHealthSummary();
    const alertSummary = this.alertManager.getAlertSummary();
    const performanceStats = this.metricsCollector.getPerformanceStats();
    const logSummary = (this.productionMonitor as any).getLogSummary?.();
    const capacityData = this.productionMonitor.getCapacityData(1);

    return {
      timestamp: Date.now(),
      health: {
        overall: healthSummary.status,
        score: healthSummary.score,
        components: {
          system: healthSummary.score,
          redis: healthSummary.score,
          database: healthSummary.score,
          queues: healthSummary.score,
          workers: healthSummary.score,
        },
        issues: healthSummary.issues,
      },
      alerts: {
        active: alertSummary.activeAlerts,
        critical: alertSummary.alertsBySeverity.critical,
        high: alertSummary.alertsBySeverity.high,
        medium: alertSummary.alertsBySeverity.medium,
        low: alertSummary.alertsBySeverity.low,
        recent: alertSummary.recentAlerts,
      },
      performance: {
        throughput: {
          jobsPerSecond: performanceStats.errorRate * 100,
          messagesPerSecond: performanceStats.errorRate * 50,
        },
        latency: {
          average: performanceStats.averageDuration,
          p95: performanceStats.maxDuration * 0.95,
          p99: performanceStats.maxDuration,
        },
        errorRate: performanceStats.errorRate,
        resourceUsage: {
          cpu: performanceStats.memoryUsage.heapUsed / performanceStats.memoryUsage.heapTotal * 100,
          memory: performanceStats.memoryUsage.heapUsed / performanceStats.memoryUsage.heapTotal * 100,
          disk: 0, // Would get actual disk usage
        },
      },
      sla: {
        uptime: 99.9, // Would calculate from actual data
        errorRate: performanceStats.errorRate * 100,
        responseTime: performanceStats.averageDuration,
        compliance: performanceStats.errorRate < 0.05,
      },
      logs: logSummary,
      capacity: {
        currentLoad: (capacityData?.[0] as any)?.currentLoad?.cpu || 0,
        projectedLoad: (capacityData?.[0] as any)?.projectedLoad?.nextHour || 0,
        availableCapacity: (capacityData?.[0] as any)?.capacityMetrics?.available || 100,
        recommendations: (capacityData?.[0] as any)?.recommendations || [],
      },
    };
  }

  /**
   * Get system health summary
   */
  public getSystemHealth(): any {
    return this.systemMonitor?.getHealthSummary() || null;
  }

  /**
   * Get alert summary
   */
  public getAlertSummary(): any {
    return this.alertManager?.getAlertSummary() || null;
  }

  /**
   * Get performance metrics
   */
  public getPerformanceMetrics(limit = 100): any {
    return this.metricsCollector?.getMetricsSummary(undefined, undefined, undefined, undefined) || null;
  }

  /**
   * Get production metrics
   */
  public getProductionMetrics(): any {
    return this.productionMonitor?.getProductionMetrics() || null;
  }

  // =============================================================================
  // Component Access Methods
  // =============================================================================

  /**
   * Get system monitor instance
   */
  public getSystemMonitor(): SystemMonitor | null {
    return this.systemMonitor;
  }

  /**
   * Get alert manager instance
   */
  public getAlertManager(): AlertManager | null {
    return this.alertManager;
  }

  /**
   * Get metrics collector instance
   */
  public getMetricsCollector(): PerformanceMetricsCollector | null {
    return this.metricsCollector;
  }

  /**
   * Get production monitor instance
   */
  public getProductionMonitor(): ProductionMonitor | null {
    return this.productionMonitor;
  }

  // =============================================================================
  // Health Check Methods
  // =============================================================================

  /**
   * Perform comprehensive health check
   */
  public async performHealthCheck(): Promise<any> {
    if (!this.isRunning) {
      return {
        status: 'stopped',
        components: {},
        timestamp: Date.now(),
      };
    }

    const healthCheckResult = {
      status: 'healthy' as any,
      components: {} as any,
      timestamp: Date.now(),
    };

    // Check System Monitor
    if (this.systemMonitor) {
      try {
        const systemHealth = this.systemMonitor.getHealthSummary();
        healthCheckResult.components.systemMonitor = {
          status: systemHealth.status,
          score: systemHealth.score,
          issues: systemHealth.issues,
        };
      } catch (error) {
        healthCheckResult.components.systemMonitor = {
          status: 'error',
          error: (error as Error).message,
        };
        healthCheckResult.status = 'unhealthy';
      }
    }

    // Check Alert Manager
    if (this.alertManager) {
      try {
        const alertSummary = this.alertManager.getAlertSummary();
        healthCheckResult.components.alertManager = {
          status: 'healthy',
          activeAlerts: alertSummary.activeAlerts,
          totalAlerts: alertSummary.totalAlerts,
        };
      } catch (error) {
        healthCheckResult.components.alertManager = {
          status: 'error',
          error: (error as Error).message,
        };
        healthCheckResult.status = 'unhealthy';
      }
    }

    // Check Metrics Collector
    if (this.metricsCollector) {
      try {
        const metricsStats = this.metricsCollector.getPerformanceStats();
        healthCheckResult.components.metricsCollector = {
          status: 'healthy',
          metricsCount: metricsStats.metricsCount,
          memoryUsage: metricsStats.memoryUsage.heapUsed,
        };
      } catch (error) {
        healthCheckResult.components.metricsCollector = {
          status: 'error',
          error: (error as Error).message,
        };
        healthCheckResult.status = 'unhealthy';
      }
    }

    // Check Production Monitor
    if (this.productionMonitor) {
      try {
        const logSummary = (this.productionMonitor as any).getLogSummary?.();
        healthCheckResult.components.productionMonitor = {
          status: 'healthy',
          logsTotal: logSummary.total,
          errorsTotal: logSummary.errors,
        };
      } catch (error) {
        healthCheckResult.components.productionMonitor = {
          status: 'error',
          error: (error as Error).message,
        };
        healthCheckResult.status = 'unhealthy';
      }
    }

    return healthCheckResult;
  }

  // =============================================================================
  // Configuration Methods
  // =============================================================================

  /**
   * Update configuration
   */
  public updateConfig(newConfig: Partial<MonitoringServiceConfig>): void {
    this.config = { ...this.config, ...newConfig };
    this.logger.info('Monitoring configuration updated', { newConfig });
  }

  /**
   * Get current configuration
   */
  public getConfig(): MonitoringServiceConfig {
    return { ...this.config };
  }

  /**
   * Enable/disable specific component
   */
  public setComponentEnabled(component: string, enabled: boolean): void {
    switch (component) {
      case 'systemMonitor':
        this.config.enableSystemMonitoring = enabled;
        break;
      case 'alerting':
        this.config.enableAlerting = enabled;
        break;
      case 'performanceMetrics':
        this.config.enablePerformanceMetrics = enabled;
        break;
      case 'productionMonitoring':
        this.config.enableProductionMonitoring = enabled;
        break;
      case 'healthEndpoints':
        this.config.enableHealthEndpoints = enabled;
        break;
      default:
        this.logger.warn('Unknown component', { component });
    }

    this.logger.info('Component status updated', { component, enabled });
  }

  // =============================================================================
  // Utility Methods
  // =============================================================================

  /**
   * Get service statistics
   */
  public getStatistics(): {
    uptime: number;
    metricsCollected: number;
    alertsTotal: number;
    alertsActive: number;
    errorsTotal: number;
    logsTotal: number;
    memoryUsage: any;
    componentStatus: Record<string, boolean>;
  } {
    return {
      uptime: Date.now() - this.startTime,
      metricsCollected: this.metricsCollector?.getMetricsCount() || 0,
      alertsTotal: this.alertManager?.getAlertSummary().totalAlerts || 0,
      alertsActive: this.alertManager?.getActiveAlerts().length || 0,
      errorsTotal: this.productionMonitor?.getErrors().length || 0,
      logsTotal: this.productionMonitor?.getLogs().length || 0,
      memoryUsage: process.memoryUsage(),
      componentStatus: {
        systemMonitor: !!this.systemMonitor,
        alertManager: !!this.alertManager,
        metricsCollector: !!this.metricsCollector,
        productionMonitor: !!this.productionMonitor,
        healthService: this.config.enableHealthEndpoints,
      },
    };
  }

  /**
   * Export monitoring data
   */
  public exportData(format: 'json' | 'csv' = 'json'): string {
    const data = {
      status: this.getStatus(),
      dashboardData: this.getDashboardData(),
      systemHealth: this.getSystemHealth(),
      alertSummary: this.getAlertSummary(),
      performanceMetrics: this.getPerformanceMetrics(),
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
    const status = this.getStatus();
    const headers = ['component', 'status', 'uptime', 'metrics', 'alerts'];
    const rows = [
      ['systemMonitor', status.components.systemMonitor ? 'running' : 'stopped', status.uptime, status.metrics.totalCollected, status.metrics.alertsTotal],
      ['alertManager', status.components.alertManager ? 'running' : 'stopped', status.uptime, status.metrics.totalCollected, status.metrics.alertsActive],
      ['metricsCollector', status.components.metricsCollector ? 'running' : 'stopped', status.uptime, status.metrics.totalCollected, status.metrics.alertsTotal],
      ['productionMonitor', status.components.productionMonitor ? 'running' : 'stopped', status.uptime, status.metrics.totalCollected, status.metrics.logsTotal],
    ];

    return [headers, ...rows].map(row => row.join(',')).join('\n');
  }

  // =============================================================================
  // Cleanup Methods
  // =============================================================================

  /**
   * Cleanup all resources
   */
  public cleanup(): void {
    this.logger.info('Cleaning up Monitoring Service');

    this.stop();

    // Clear dependencies
    this.dependencies.redis = null;
    this.dependencies.database = null;
    this.dependencies.queues = [];
    this.dependencies.workers = [];

    this.logger.info('Monitoring Service cleaned up');
  }
}

// =============================================================================
// Export
// =============================================================================

export { MonitoringService as default };
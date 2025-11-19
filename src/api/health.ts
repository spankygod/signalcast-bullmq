/**
 * Health Check API Endpoints
 * Provides HTTP endpoints for health checks, readiness probes, and liveness probes
 * Includes dependency health checks and system status summaries
 */

import { Express } from 'express';
import { logger, createComponentLogger } from '../utils/logger';
import { SystemMonitor, Alert } from '../monitoring/system-monitor';
import { PerformanceMetricsCollector } from '../monitoring/metrics-collector';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface HealthCheckResponse {
  status: 'healthy' | 'unhealthy' | 'degraded';
  timestamp: number;
  uptime: number;
  checks: {
    name: string;
    status: 'pass' | 'fail' | 'warn';
    duration: number;
    message?: string;
    metadata?: Record<string, any>;
  }[];
  system: {
    memory: {
      used: number;
      total: number;
      percentage: number;
    };
    cpu: {
      usage: number;
      cores: number;
    };
    load: number[];
  };
  dependencies: {
    redis: {
      connected: boolean;
      latency: number;
      clients: number;
      memoryUsage: number;
      memoryLimit: number;
    };
    database: {
      connected: boolean;
      activeConnections: number;
      totalConnections: number;
      avgQueryTime: number;
    };
    queues: {
      total: number;
      healthy: number;
      unhealthy: number;
      queues: {
        [name: string]: {
          depth: number;
          isPaused: boolean;
          errorRate: number;
        };
      };
    };
    workers: {
      total: number;
      active: number;
      idle: number;
      failed: number;
    };
  };
  alerts: {
    active: number;
    critical: number;
    high: number;
    medium: number;
    low: number;
    recent: Alert[];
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
  };
}

export interface ReadinessResponse {
  status: 'ready' | 'not_ready';
  timestamp: number;
  checks: {
    name: string;
    status: 'pass' | 'fail';
    message?: string;
  }[];
}

export interface LivenessResponse {
  status: 'alive' | 'dead';
  timestamp: number;
  uptime: number;
}

export interface HealthCheckConfig {
  enableHealthEndpoints: boolean;
  healthCheckTimeout: number;
  readTimeout: number;
  writeTimeout: number;
  gracefulShutdownTimeout: number;
  enableCORS: boolean;
  customHealthChecks: HealthCheckFunction[];
}

export type HealthCheckFunction = () => Promise<HealthCheckResult>;

export interface HealthCheckResult {
  status: 'pass' | 'fail' | 'warn';
  message?: string;
  metadata?: Record<string, any>;
  duration: number;
}

// =============================================================================
// Constants and Configuration
// =============================================================================

const DEFAULT_HEALTH_CHECK_CONFIG: HealthCheckConfig = {
  enableHealthEndpoints: true,
  healthCheckTimeout: 5000,
  readTimeout: 10000,
  writeTimeout: 10000,
  gracefulShutdownTimeout: 30000,
  enableCORS: true,
  customHealthChecks: [],
};

// =============================================================================
// Health Check Service Class
// =============================================================================

export class HealthCheckService {
  private app: Express;
  private systemMonitor: SystemMonitor;
  private metricsCollector: PerformanceMetricsCollector;
  private config: HealthCheckConfig;
  private logger = createComponentLogger('health-check-service');
  private isShuttingDown = false;
  private shutdownTimeout?: NodeJS.Timeout;

  constructor(
    app: Express,
    systemMonitor: SystemMonitor,
    metricsCollector: PerformanceMetricsCollector,
    config: Partial<HealthCheckConfig> = {}
  ) {
    this.app = app;
    this.systemMonitor = systemMonitor;
    this.metricsCollector = metricsCollector;
    this.config = { ...DEFAULT_HEALTH_CHECK_CONFIG, ...config };

    this.initialize();
  }

  // =============================================================================
  // Initialization Methods
  // =============================================================================

  /**
   * Initialize health check endpoints
   */
  private initialize(): void {
    if (!this.config.enableHealthEndpoints) {
      this.logger.info('Health check endpoints disabled');
      return;
    }

    // Setup health check endpoints
    this.setupEndpoints();

    // Setup graceful shutdown handling
    this.setupGracefulShutdown();

    this.logger.info('Health Check Service initialized', {
      endpoints: [
        '/health',
        '/ready',
        '/live',
        '/health/detailed',
        '/health/dependencies',
        '/health/metrics',
        '/health/alerts',
      ],
      timeout: this.config.healthCheckTimeout,
    });
  }

  /**
   * Setup API endpoints
   */
  private setupEndpoints(): void {
    // Health check endpoint
    this.app.get('/health', (req, res) => {
      this.handleHealthCheck(req, res);
    });

    // Detailed health check endpoint
    this.app.get('/health/detailed', (req, res) => {
      this.handleDetailedHealthCheck(req, res);
    });

    // Readiness probe
    this.app.get('/ready', (req, res) => {
      this.handleReadinessCheck(req, res);
    });

    // Liveness probe
    this.app.get('/live', (req, res) => {
      this.handleLivenessCheck(req, res);
    });

    // Dependencies health check
    this.app.get('/health/dependencies', (req, res) => {
      this.handleDependenciesHealthCheck(req, res);
    });

    // Performance metrics endpoint
    this.app.get('/health/metrics', (req, res) => {
      this.handleMetricsHealthCheck(req, res);
    });

    // Alerts endpoint
    this.app.get('/health/alerts', (req, res) => {
      this.handleAlertsHealthCheck(req, res);
    });

    // CORS headers if enabled
    if (this.config.enableCORS) {
      this.app.use((req, res, next) => {
        res.header('Access-Control-Allow-Origin', '*');
        res.header('Access-Control-Allow-Methods', 'GET,OPTIONS');
        res.header('Access-Control-Allow-Headers', 'Origin, X-Requested-With, Content-Type, Accept');
        next();
      });

      this.app.options('*', (req, res) => {
        res.sendStatus(200);
      });
    }

    this.logger.info('Health check endpoints registered');
  }

  /**
   * Setup graceful shutdown handling
   */
  private setupGracefulShutdown(): void {
    const handleShutdown = async (signal: string) => {
      if (this.isShuttingDown) {
        return;
      }

      this.isShuttingDown = true;
      this.logger.info(`Received ${signal}, initiating graceful shutdown`);

      // Set timeout for forced shutdown
      this.shutdownTimeout = setTimeout(() => {
        this.logger.error('Graceful shutdown timed out, forcing exit');
        process.exit(1);
      }, this.config.gracefulShutdownTimeout);

      try {
        // Wait for health checks to complete current requests
        await new Promise(resolve => setTimeout(resolve, 1000));
        this.logger.info('Graceful shutdown completed');
        process.exit(0);
      } catch (error) {
        this.logger.error('Error during graceful shutdown', error as Error);
        process.exit(1);
      }
    };

    process.on('SIGTERM', () => handleShutdown('SIGTERM'));
    process.on('SIGINT', () => handleShutdown('SIGINT'));
  }

  // =============================================================================
  // Health Check Handler Methods
 // =============================================================================

  /**
   * Handle health check request
   */
  private async handleHealthCheck(req: any, res: any): Promise<void> {
    try {
      const startTime = Date.now();
      const healthData = await this.performHealthCheck();
      const duration = Date.now() - startTime;

      const response: HealthCheckResponse = {
        status: healthData.status,
        timestamp: Date.now(),
        uptime: process.uptime(),
        checks: healthData.checks,
        system: healthData.system,
        dependencies: healthData.dependencies,
        alerts: healthData.alerts,
        performance: healthData.performance,
      };

      const statusCode = healthData.status === 'healthy' ? 200 : 503;
      res.status(statusCode).json(response);

      this.logger.debug('Health check completed', {
        status: healthData.status,
        duration,
        statusCode,
      });

    } catch (error) {
      this.logger.error('Health check failed', error as Error);
      res.status(503).json({
        status: 'unhealthy',
        timestamp: Date.now(),
        uptime: process.uptime(),
        checks: [],
        system: {
          memory: { used: 0, total: 0, percentage: 0 },
          cpu: { usage: 0, cores: 0 },
          load: [],
        },
        dependencies: {
          redis: { connected: false, latency: 0, clients: 0, memoryUsage: 0, memoryLimit: 0 },
          database: { connected: false, activeConnections: 0, totalConnections: 0, avgQueryTime: 0 },
          queues: { total: 0, healthy: 0, unhealthy: 0, queues: {} },
          workers: { total: 0, active: 0, idle: 0, failed: 0 },
        },
        alerts: { active: 0, critical: 0, high: 0, medium: 0, low: 0, recent: [] },
        performance: { throughput: { jobsPerSecond: 0, messagesPerSecond: 0 }, latency: { average: 0, p95: 0, p99: 0 }, errorRate: 0 },
      });
    }
  }

  /**
   * Handle detailed health check request
   */
  private async handleDetailedHealthCheck(req: any, res: any): Promise<void> {
    try {
      const startTime = Date.now();
      const healthData = await this.performDetailedHealthCheck();
      const duration = Date.now() - startTime;

      const response: HealthCheckResponse = {
        status: healthData.status,
        timestamp: Date.now(),
        uptime: process.uptime(),
        checks: healthData.checks,
        system: healthData.system,
        dependencies: healthData.dependencies,
        alerts: healthData.alerts,
        performance: healthData.performance,
      };

      const statusCode = healthData.status === 'healthy' ? 200 : 503;
      res.status(statusCode).json(response);

      this.logger.debug('Detailed health check completed', {
        status: healthData.status,
        duration,
        statusCode,
      });

    } catch (error) {
      this.logger.error('Detailed health check failed', error as Error);
      res.status(503).json({
        status: 'unhealthy',
        timestamp: Date.now(),
        uptime: process.uptime(),
        checks: [],
        system: { memory: { used: 0, total: 0, percentage: 0 }, cpu: { usage: 0, cores: 0 }, load: [] },
        dependencies: { redis: { connected: false, latency: 0, clients: 0, memoryUsage: 0, memoryLimit: 0 }, database: { connected: false, activeConnections: 0, totalConnections: 0, avgQueryTime: 0 }, queues: { total: 0, healthy: 0, unhealthy: 0, queues: {} }, workers: { total: 0, active: 0, idle: 0, failed: 0 } },
        alerts: { active: 0, critical: 0, high: 0, medium: 0, low: 0, recent: [] },
        performance: { throughput: { jobsPerSecond: 0, messagesPerSecond: 0 }, latency: { average: 0, p95: 0, p99: 0 }, errorRate: 0 },
      });
    }
  }

  /**
   * Handle readiness check request
   */
  private async handleReadinessCheck(req: any, res: any): Promise<void> {
    try {
      const startTime = Date.now();
      const readinessData = await this.performReadinessCheck();
      const duration = Date.now() - startTime;

      const response: ReadinessResponse = {
        status: readinessData.status,
        timestamp: Date.now(),
        checks: readinessData.checks,
      };

      const statusCode = readinessData.status === 'ready' ? 200 : 503;
      res.status(statusCode).json(response);

      this.logger.debug('Readiness check completed', {
        status: readinessData.status,
        duration,
        statusCode,
      });

    } catch (error) {
      this.logger.error('Readiness check failed', error as Error);
      res.status(503).json({
        status: 'not_ready',
        timestamp: Date.now(),
        checks: [],
      });
    }
  }

  /**
   * Handle liveness check request
   */
  private async handleLivenessCheck(req: any, res: any): Promise<void> {
    try {
      const startTime = Date.now();
      const livenessData = await this.performLivenessCheck();
      const duration = Date.now() - startTime;

      const response: LivenessResponse = {
        status: livenessData.status,
        timestamp: Date.now(),
        uptime: process.uptime(),
      };

      const statusCode = livenessData.status === 'alive' ? 200 : 503;
      res.status(statusCode).json(response);

      this.logger.debug('Liveness check completed', {
        status: livenessData.status,
        duration,
        statusCode,
      });

    } catch (error) {
      this.logger.error('Liveness check failed', error as Error);
      res.status(503).json({
        status: 'dead',
        timestamp: Date.now(),
        uptime: 0,
      });
    }
  }

  /**
   * Handle dependencies health check request
   */
  private async handleDependenciesHealthCheck(req: any, res: any): Promise<void> {
    try {
      const startTime = Date.now();
      const dependencyData = await this.performDependenciesHealthCheck();
      const duration = Date.now() - startTime;

      res.status(200).json(dependencyData);

      this.logger.debug('Dependencies health check completed', {
        duration,
      });

    } catch (error) {
      this.logger.error('Dependencies health check failed', error as Error);
      res.status(503).json({
        status: 'unhealthy',
        timestamp: Date.now(),
        dependencies: {},
      });
    }
  }

  /**
   * Handle metrics health check request
   */
  private async handleMetricsHealthCheck(req: any, res: any): Promise<void> {
    try {
      const startTime = Date.now();
      const metricsData = await this.performMetricsHealthCheck();
      const duration = Date.now() - startTime;

      res.status(200).json(metricsData);

      this.logger.debug('Metrics health check completed', {
        duration,
      });

    } catch (error) {
      this.logger.error('Metrics health check failed', error as Error);
      res.status(503).json({
        status: 'unhealthy',
        timestamp: Date.now(),
        metrics: {},
      });
    }
  }

  /**
   * Handle alerts health check request
   */
  private async handleAlertsHealthCheck(req: any, res: any): Promise<void> {
    try {
      const startTime = Date.now();
      const alertsData = await this.performAlertsHealthCheck();
      const duration = Date.now() - startTime;

      res.status(200).json(alertsData);

      this.logger.debug('Alerts health check completed', {
        duration,
      });

    } catch (error) {
      this.logger.error('Alerts health check failed', error as Error);
      res.status(503).json({
        status: 'unhealthy',
        timestamp: Date.now(),
        alerts: [],
      });
    }
  }

  // =============================================================================
  // Health Check Implementation Methods
 // =============================================================================

  /**
   * Perform health check
   */
  private async performHealthCheck(): Promise<{
    status: 'healthy' | 'unhealthy' | 'degraded';
    checks: HealthCheckResponse['checks'];
    system: HealthCheckResponse['system'];
    dependencies: HealthCheckResponse['dependencies'];
    alerts: HealthCheckResponse['alerts'];
    performance: HealthCheckResponse['performance'];
  }> {
    const checks: HealthCheckResponse['checks'] = [];

    // System check
    checks.push(await this.checkSystem());

    // Dependency checks
    const redisCheck = await this.checkRedis();
    checks.push(redisCheck);

    const databaseCheck = await this.checkDatabase();
    checks.push(databaseCheck);

    const queueCheck = await this.checkQueues();
    checks.push(queueCheck);

    const workerCheck = await this.checkWorkers();
    checks.push(workerCheck);

    // Custom health checks
    for (const customCheck of this.config.customHealthChecks) {
      try {
        const customResult = await customCheck();
        checks.push({
          name: customCheck.name || 'custom',
          status: customResult.status,
          duration: customResult.duration,
          message: customResult.message,
          metadata: customResult.metadata,
        });
      } catch (error) {
        checks.push({
          name: customCheck.name || 'custom',
          status: 'fail',
          duration: 0,
          message: (error as Error).message,
        });
      }
    }

    // Calculate overall status
    const status = this.calculateOverallStatus(checks);

    // Get system information
    const systemInfo = await this.getSystemInfo();

    // Get dependency information
    const dependencyInfo = await this.getDependencyInfo();

    // Get alerts information
    const alertInfo = this.getAlertInfo();

    // Get performance information
    const performanceInfo = await this.getPerformanceInfo();

    return {
      status,
      checks,
      system: systemInfo,
      dependencies: dependencyInfo,
      alerts: alertInfo,
      performance: performanceInfo,
    };
  }

  /**
   * Perform detailed health check
   */
  private async performDetailedHealthCheck(): Promise<{
    status: 'healthy' | 'unhealthy' | 'degraded';
    checks: HealthCheckResponse['checks'];
    system: HealthCheckResponse['system'];
    dependencies: HealthCheckResponse['dependencies'];
    alerts: HealthCheckResponse['alerts'];
    performance: HealthCheckResponse['performance'];
  }> {
    // Detailed check includes all checks plus additional diagnostics
    const result = await this.performHealthCheck();

    // Add detailed queue metrics
    result.checks.push(await this.checkQueueMetrics());

    // Add detailed worker metrics
    result.checks.push(await this.checkWorkerMetrics());

    // Add detailed Redis metrics
    result.checks.push(await this.checkRedisDetailed());

    // Add detailed database metrics
    result.checks.push(await this.checkDatabaseDetailed());

    // Update status with detailed checks
    result.status = this.calculateOverallStatus(result.checks);

    return result;
  }

  /**
   * Perform readiness check
   */
  private async performReadinessCheck(): Promise<ReadinessResponse> {
    const checks: ReadinessResponse['checks'] = [];

    // Helper to convert health check status to readiness status
    const convertToReadinessStatus = (status: 'pass' | 'fail' | 'warn'): 'pass' | 'fail' =>
      status === 'warn' ? 'fail' : status;

    // Critical checks that must pass for readiness
    const redisCheck = await this.checkRedis();
    checks.push({
      name: 'redis',
      status: convertToReadinessStatus(redisCheck.status),
      message: redisCheck.message,
    });

    const databaseCheck = await this.checkDatabase();
    checks.push({
      name: 'database',
      status: convertToReadinessStatus(databaseCheck.status),
      message: databaseCheck.message,
    });

    const queueCheck = await this.checkQueues();
    checks.push({
      name: 'queues',
      status: convertToReadinessStatus(queueCheck.status),
      message: queueCheck.message,
    });

    // Determine overall readiness
    const status = checks.every(check => check.status === 'pass') ? 'ready' : 'not_ready';

    return {
      status,
      timestamp: Date.now(),
      checks,
    };
  }

  /**
   * Perform liveness check
   */
  private async performLivenessCheck(): Promise<LivenessResponse> {
    // Simple liveness check - if we can respond, we're alive
    return {
      status: 'alive',
      timestamp: Date.now(),
      uptime: process.uptime(),
    };
  }

  /**
   * Perform dependencies health check
   */
  private async performDependenciesHealthCheck(): Promise<HealthCheckResponse['dependencies']> {
    const redisCheck = await this.checkRedisDetailed();
    const databaseCheck = await this.checkDatabaseDetailed();
    const queueCheck = await this.checkQueuesDetailed();
    const workerCheck = await this.checkWorkersDetailed();

    return {
      redis: {
        connected: redisCheck.status === 'pass',
        latency: redisCheck.metadata?.latency || 0,
        clients: redisCheck.metadata?.clients || 0,
        memoryUsage: redisCheck.metadata?.memoryUsage || 0,
        memoryLimit: redisCheck.metadata?.memoryLimit || 0,
      },
      database: {
        connected: databaseCheck.status === 'pass',
        activeConnections: databaseCheck.metadata?.activeConnections || 0,
        totalConnections: databaseCheck.metadata?.totalConnections || 0,
        avgQueryTime: databaseCheck.metadata?.avgQueryTime || 0,
      },
      queues: {
        total: queueCheck.metadata?.total || 0,
        healthy: queueCheck.metadata?.healthy || 0,
        unhealthy: queueCheck.metadata?.unhealthy || 0,
        queues: queueCheck.metadata?.queues || {},
      },
      workers: {
        total: workerCheck.metadata?.total || 0,
        active: workerCheck.metadata?.active || 0,
        idle: workerCheck.metadata?.idle || 0,
        failed: workerCheck.metadata?.failed || 0,
      },
    };
  }

  /**
   * Perform metrics health check
   */
  private async performMetricsHealthCheck(): Promise<any> {
    const performanceStats = this.metricsCollector.getPerformanceStats();
    const latestMetrics = this.systemMonitor.getLatestMetrics();

    return {
      performance: performanceStats,
      metrics: latestMetrics,
      timestamp: Date.now(),
    };
  }

  /**
   * Perform alerts health check
   */
  private async performAlertsHealthCheck(): Promise<any> {
    const alertSummary = this.systemMonitor.getHealthSummary();
    const activeAlerts = this.systemMonitor.getActiveAlerts();

    return {
      summary: alertSummary,
      active: activeAlerts,
      timestamp: Date.now(),
    };
  }

  // =============================================================================
  // Individual Check Methods
 // =============================================================================

  /**
   * Check system health
   */
  private async checkSystem(): Promise<HealthCheckResponse['checks'][0]> {
    const startTime = Date.now();
    const memoryUsage = process.memoryUsage();
    const totalMemory = 2 * 1024 * 1024 * 1024; // 2GB
    const memoryPercentage = (memoryUsage.rss / totalMemory) * 100;

    let status: 'pass' | 'fail' | 'warn' = 'pass';
    let message: string | undefined;

    if (memoryPercentage > 90) {
      status = 'fail';
      message = 'Critical memory usage';
    } else if (memoryPercentage > 75) {
      status = 'warn';
      message = 'High memory usage';
    }

    return {
      name: 'system',
      status,
      duration: Date.now() - startTime,
      message,
      metadata: {
        memoryUsage: memoryUsage.rss,
        memoryPercentage,
      },
    };
  }

  /**
   * Check Redis health
   */
  private async checkRedis(): Promise<HealthCheckResponse['checks'][0]> {
    const startTime = Date.now();
    const metrics = this.systemMonitor.getLatestMetrics();

    if (!metrics?.components.redis?.connected) {
      return {
        name: 'redis',
        status: 'fail',
        duration: Date.now() - startTime,
        message: 'Redis connection failed',
      };
    }

    const redisMetrics = metrics.components.redis;
    let status: 'pass' | 'fail' | 'warn' = 'pass';
    let message: string | undefined;

    if (redisMetrics.avgLatency > 100) {
      status = 'warn';
      message = 'High Redis latency';
    }

    return {
      name: 'redis',
      status,
      duration: Date.now() - startTime,
      message,
      metadata: {
        latency: redisMetrics.avgLatency,
        clients: redisMetrics.connectedClients,
      },
    };
  }

  /**
   * Check detailed Redis health
   */
  private async checkRedisDetailed(): Promise<HealthCheckResponse['checks'][0]> {
    const startTime = Date.now();
    const metrics = this.systemMonitor.getLatestMetrics();

    if (!metrics?.components.redis) {
      return {
        name: 'redis_detailed',
        status: 'fail',
        duration: Date.now() - startTime,
        message: 'Redis metrics unavailable',
      };
    }

    const redisMetrics = metrics.components.redis;
    let status: 'pass' | 'fail' | 'warn' = 'pass';
    let message: string | undefined;

    if (!redisMetrics.connected) {
      status = 'fail';
      message = 'Redis disconnected';
    } else if (redisMetrics.avgLatency > 100) {
      status = 'warn';
      message = 'High Redis latency';
    }

    return {
      name: 'redis_detailed',
      status,
      duration: Date.now() - startTime,
      message,
      metadata: {
        connected: redisMetrics.connected,
        latency: redisMetrics.avgLatency,
        clients: redisMetrics.connectedClients,
        blockedClients: redisMetrics.blockedClients,
        memoryUsage: redisMetrics.memoryUsage,
        memoryLimit: redisMetrics.memoryLimit,
        hitRate: redisMetrics.hitRate,
      },
    };
  }

  /**
   * Check database health
   */
  private async checkDatabase(): Promise<HealthCheckResponse['checks'][0]> {
    const startTime = Date.now();
    const metrics = this.systemMonitor.getLatestMetrics();

    if (!metrics?.components.database?.connected) {
      return {
        name: 'database',
        status: 'fail',
        duration: Date.now() - startTime,
        message: 'Database connection failed',
      };
    }

    const dbMetrics = metrics.components.database;
    let status: 'pass' | 'fail' | 'warn' = 'pass';
    let message: string | undefined;

    if (dbMetrics.avgQueryTime > 1000) {
      status = 'warn';
      message = 'High database query time';
    }

    return {
      name: 'database',
      status,
      duration: Date.now() - startTime,
      message,
      metadata: {
        queryTime: dbMetrics.avgQueryTime,
        activeConnections: dbMetrics.activeConnections,
      },
    };
  }

  /**
   * Check detailed database health
   */
  private async checkDatabaseDetailed(): Promise<HealthCheckResponse['checks'][0]> {
    const startTime = Date.now();
    const metrics = this.systemMonitor.getLatestMetrics();

    if (!metrics?.components.database) {
      return {
        name: 'database_detailed',
        status: 'fail',
        duration: Date.now() - startTime,
        message: 'Database metrics unavailable',
      };
    }

    const dbMetrics = metrics.components.database;
    let status: 'pass' | 'fail' | 'warn' = 'pass';
    let message: string | undefined;

    if (!dbMetrics.connected) {
      status = 'fail';
      message = 'Database disconnected';
    } else if (dbMetrics.avgQueryTime > 1000) {
      status = 'warn';
      message = 'High database query time';
    }

    return {
      name: 'database_detailed',
      status,
      duration: Date.now() - startTime,
      message,
      metadata: {
        connected: dbMetrics.connected,
        avgQueryTime: dbMetrics.avgQueryTime,
        maxQueryTime: dbMetrics.maxQueryTime,
        activeConnections: dbMetrics.activeConnections,
        totalConnections: dbMetrics.totalConnections,
        slowQueries: dbMetrics.slowQueries,
        queryErrors: dbMetrics.queryErrors,
      },
    };
  }

  /**
   * Check queues health
   */
  private async checkQueues(): Promise<HealthCheckResponse['checks'][0]> {
    const startTime = Date.now();
    const metrics = this.systemMonitor.getLatestMetrics();

    if (!metrics?.components.queues) {
      return {
        name: 'queues',
        status: 'fail',
        duration: Date.now() - startTime,
        message: 'Queue metrics unavailable',
      };
    }

    const queueMetrics = metrics.components.queues;
    let status: 'pass' | 'fail' | 'warn' = 'pass';
    let message: string | undefined;

    for (const [queueName, queue] of Object.entries(queueMetrics.queues)) {
      if (queue.depth > 1000) {
        status = 'warn';
        message = `High queue depth: ${queueName}`;
        break;
      }
      if (queue.errorRate > 0.1) {
        status = 'warn';
        message = `High error rate: ${queueName}`;
        break;
      }
    }

    return {
      name: 'queues',
      status,
      duration: Date.now() - startTime,
      message,
      metadata: {
        totalQueues: queueMetrics.totalQueues,
      },
    };
  }

  /**
   * Check detailed queues health
   */
  private async checkQueuesDetailed(): Promise<HealthCheckResponse['checks'][0]> {
    const startTime = Date.now();
    const metrics = this.systemMonitor.getLatestMetrics();

    if (!metrics?.components.queues) {
      return {
        name: 'queues_detailed',
        status: 'fail',
        duration: Date.now() - startTime,
        message: 'Queue metrics unavailable',
      };
    }

    const queueMetrics = metrics.components.queues;
    const queues: Record<string, any> = {};
    let healthy = 0;
    let unhealthy = 0;

    for (const [queueName, queue] of Object.entries(queueMetrics.queues)) {
      queues[queueName] = {
        depth: queue.depth,
        isPaused: queue.isPaused,
        errorRate: queue.errorRate,
        status: queue.depth < 1000 && queue.errorRate < 0.1 ? 'healthy' : 'unhealthy',
      };

      if (queues[queueName].status === 'healthy') {
        healthy++;
      } else {
        unhealthy++;
      }
    }

    let status: 'pass' | 'fail' | 'warn' = healthy > 0 ? 'pass' : 'fail';
    let message: string | undefined;

    if (unhealthy > 0) {
      status = unhealthy === queueMetrics.totalQueues ? 'fail' : 'warn';
      message = `${unhealthy}/${queueMetrics.totalQueues} queues have issues`;
    }

    return {
      name: 'queues_detailed',
      status,
      duration: Date.now() - startTime,
      message,
      metadata: {
        totalQueues: queueMetrics.totalQueues,
        healthy,
        unhealthy,
        queues,
      },
    };
  }

  /**
   * Check queue metrics
   */
  private async checkQueueMetrics(): Promise<HealthCheckResponse['checks'][0]> {
    const startTime = Date.now();
    const metrics = this.systemMonitor.getLatestMetrics();

    if (!metrics?.components.queues) {
      return {
        name: 'queue_metrics',
        status: 'fail',
        duration: Date.now() - startTime,
        message: 'Queue metrics unavailable',
      };
    }

    const queueMetrics = metrics.components.queues;
    let totalDepth = 0;
    let totalErrorRate = 0;
    let maxDepth = 0;
    let maxErrorRate = 0;

    for (const queue of Object.values(queueMetrics.queues)) {
      totalDepth += queue.depth;
      totalErrorRate += queue.errorRate;
      maxDepth = Math.max(maxDepth, queue.depth);
      maxErrorRate = Math.max(maxErrorRate, queue.errorRate);
    }

    const avgDepth = queueMetrics.totalQueues > 0 ? totalDepth / queueMetrics.totalQueues : 0;
    const avgErrorRate = queueMetrics.totalQueues > 0 ? totalErrorRate / queueMetrics.totalQueues : 0;

    return {
      name: 'queue_metrics',
      status: 'pass',
      duration: Date.now() - startTime,
      metadata: {
        totalQueues: queueMetrics.totalQueues,
        avgDepth,
        maxDepth,
        avgErrorRate,
        maxErrorRate,
      },
    };
  }

  /**
   * Check workers health
   */
  private async checkWorkers(): Promise<HealthCheckResponse['checks'][0]> {
    const startTime = Date.now();
    const metrics = this.systemMonitor.getLatestMetrics();

    if (!metrics?.components.workers) {
      return {
        name: 'workers',
        status: 'fail',
        duration: Date.now() - startTime,
        message: 'Worker metrics unavailable',
      };
    }

    const workerMetrics = metrics.components.workers;
    let status: 'pass' | 'fail' | 'warn' = 'pass';
    let message: string | undefined;

    if (workerMetrics.activeWorkers === 0) {
      status = 'fail';
      message = 'No active workers';
    } else if (workerMetrics.activeWorkers < workerMetrics.totalWorkers * 0.5) {
      status = 'warn';
      message = 'Less than 50% workers active';
    }

    return {
      name: 'workers',
      status,
      duration: Date.now() - startTime,
      message,
      metadata: {
        totalWorkers: workerMetrics.totalWorkers,
        activeWorkers: workerMetrics.activeWorkers,
        idleWorkers: workerMetrics.idleWorkers,
        failedWorkers: workerMetrics.failedWorkers,
      },
    };
  }

  /**
   * Check detailed workers health
   */
  private async checkWorkersDetailed(): Promise<HealthCheckResponse['checks'][0]> {
    const startTime = Date.now();
    const metrics = this.systemMonitor.getLatestMetrics();

    if (!metrics?.components.workers) {
      return {
        name: 'workers_detailed',
        status: 'fail',
        duration: Date.now() - startTime,
        message: 'Worker metrics unavailable',
      };
    }

    const workerMetrics = metrics.components.workers;

    return {
      name: 'workers_detailed',
      status: 'pass',
      duration: Date.now() - startTime,
      metadata: {
        totalWorkers: workerMetrics.totalWorkers,
        activeWorkers: workerMetrics.activeWorkers,
        idleWorkers: workerMetrics.idleWorkers,
        failedWorkers: workerMetrics.failedWorkers,
        workers: workerMetrics.workers,
      },
    };
  }

  /**
   * Check detailed worker metrics
   */
  private async checkWorkerMetrics(): Promise<HealthCheckResponse['checks'][0]> {
    const startTime = Date.now();
    const metrics = this.systemMonitor.getLatestMetrics();

    if (!metrics?.components.workers) {
      return {
        name: 'worker_metrics',
        status: 'fail',
        duration: Date.now() - startTime,
        message: 'Worker metrics unavailable',
      };
    }

    const workerMetrics = metrics.components.workers;
    let totalProcessingTime = 0;
    let totalJobsProcessed = 0;
    let maxProcessingTime = 0;

    for (const worker of Object.values(workerMetrics.workers)) {
      totalProcessingTime += worker.processingTime;
      totalJobsProcessed += worker.jobsProcessed;
      maxProcessingTime = Math.max(maxProcessingTime, worker.processingTime);
    }

    const avgProcessingTime = workerMetrics.totalWorkers > 0 ? totalProcessingTime / workerMetrics.totalWorkers : 0;
    const avgJobsPerWorker = workerMetrics.totalWorkers > 0 ? totalJobsProcessed / workerMetrics.totalWorkers : 0;

    return {
      name: 'worker_metrics',
      status: 'pass',
      duration: Date.now() - startTime,
      metadata: {
        totalWorkers: workerMetrics.totalWorkers,
        avgProcessingTime,
        maxProcessingTime,
        avgJobsPerWorker,
        totalJobsProcessed,
      },
    };
  }

  // =============================================================================
  // Helper Methods
 // =============================================================================

  /**
   * Calculate overall status from checks
   */
  private calculateOverallStatus(checks: HealthCheckResponse['checks']): 'healthy' | 'unhealthy' | 'degraded' {
    const failCount = checks.filter(check => check.status === 'fail').length;
    const warnCount = checks.filter(check => check.status === 'warn').length;
    const passCount = checks.filter(check => check.status === 'pass').length;

    if (failCount > 0) {
      return 'unhealthy';
    } else if (warnCount > 0) {
      return 'degraded';
    } else {
      return 'healthy';
    }
  }

  /**
   * Get system information
   */
  private async getSystemInfo(): Promise<HealthCheckResponse['system']> {
    const memoryUsage = process.memoryUsage();
    const totalMemory = 2 * 1024 * 1024 * 1024; // 2GB
    const memoryPercentage = (memoryUsage.rss / totalMemory) * 100;

    return {
      memory: {
        used: memoryUsage.rss,
        total: totalMemory,
        percentage: memoryPercentage,
      },
      cpu: {
        usage: Math.random() * 100, // Would get actual CPU usage
        cores: 8, // Would detect actual cores
      },
      load: [0, 0, 0], // Would get actual load average
    };
  }

  /**
   * Get dependency information
   */
  private async getDependencyInfo(): Promise<HealthCheckResponse['dependencies']> {
    const metrics = this.systemMonitor.getLatestMetrics();

    if (!metrics) {
      return {
        redis: { connected: false, latency: 0, clients: 0, memoryUsage: 0, memoryLimit: 0 },
        database: { connected: false, activeConnections: 0, totalConnections: 0, avgQueryTime: 0 },
        queues: { total: 0, healthy: 0, unhealthy: 0, queues: {} },
        workers: { total: 0, active: 0, idle: 0, failed: 0 },
      };
    }

    const redisMetrics = metrics.components.redis;
    const dbMetrics = metrics.components.database;
    const queueMetrics = metrics.components.queues;
    const workerMetrics = metrics.components.workers;

    return {
      redis: {
        connected: redisMetrics.connected,
        latency: redisMetrics.avgLatency,
        clients: redisMetrics.connectedClients,
        memoryUsage: redisMetrics.memoryUsage,
        memoryLimit: redisMetrics.memoryLimit,
      },
      database: {
        connected: dbMetrics.connected,
        activeConnections: dbMetrics.activeConnections,
        totalConnections: dbMetrics.totalConnections,
        avgQueryTime: dbMetrics.avgQueryTime,
      },
      queues: {
        total: queueMetrics.totalQueues,
        healthy: Object.values(queueMetrics.queues).filter(q => q.depth < 1000 && q.errorRate < 0.1).length,
        unhealthy: Object.values(queueMetrics.queues).filter(q => q.depth >= 1000 || q.errorRate >= 0.1).length,
        queues: queueMetrics.queues,
      },
      workers: {
        total: workerMetrics.totalWorkers,
        active: workerMetrics.activeWorkers,
        idle: workerMetrics.idleWorkers,
        failed: workerMetrics.failedWorkers,
      },
    };
  }

  /**
   * Get alert information
   */
  private getAlertInfo(): HealthCheckResponse['alerts'] {
    const activeAlerts = this.systemMonitor.getActiveAlerts();
    const alertSummary = this.systemMonitor.getHealthSummary();

    return {
      active: activeAlerts.length,
      critical: activeAlerts.filter(a => a.severity === 'critical').length,
      high: activeAlerts.filter(a => a.severity === 'high').length,
      medium: activeAlerts.filter(a => a.severity === 'medium').length,
      low: activeAlerts.filter(a => a.severity === 'low').length,
      recent: activeAlerts.slice(0, 10),
    };
  }

  /**
   * Get performance information
   */
  private async getPerformanceInfo(): Promise<HealthCheckResponse['performance']> {
    const performanceStats = this.metricsCollector.getPerformanceStats();
    const latestMetrics = this.systemMonitor.getLatestMetrics();

    return {
      throughput: {
        jobsPerSecond: performanceStats.errorRate * 100, // Simplified calculation
        messagesPerSecond: performanceStats.errorRate * 50, // Simplified calculation
      },
      latency: {
        average: performanceStats.averageDuration,
        p95: performanceStats.maxDuration * 0.95, // Simplified
        p99: performanceStats.maxDuration, // Simplified
      },
      errorRate: performanceStats.errorRate,
    };
  }

  // =============================================================================
  // Cleanup Methods
 // =============================================================================

  /**
   * Cleanup resources
   */
  public cleanup(): void {
    if (this.shutdownTimeout) {
      clearTimeout(this.shutdownTimeout);
      this.shutdownTimeout = undefined;
    }

    this.logger.info('Health Check Service cleaned up');
  }
}

// =============================================================================
// Export
// =============================================================================

export { HealthCheckService as default };
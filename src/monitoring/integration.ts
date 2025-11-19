/**
 * Monitoring Integration Example
 * Demonstrates how to integrate the monitoring system with the main application
 */

import { MonitoringService } from './monitoring-service';
import { HealthCheckService } from '../api/health';
import express from 'express';
import type { Redis } from 'ioredis';
import type { Pool } from 'pg';
import type { Queue, Worker } from 'bullmq';

// =============================================================================
// Example Usage
// =============================================================================

/**
 * Example of how to integrate monitoring into your main application
 */
export class MonitoringIntegration {
  private monitoringService: MonitoringService;
  private healthService: HealthCheckService;
  private app: express.Application;
  private isInitialized = false;

  constructor(app: express.Application) {
    this.app = app;
    this.monitoringService = new MonitoringService({
      enableMonitoring: true,
      enableSystemMonitoring: true,
      enableAlerting: true,
      enablePerformanceMetrics: true,
      enableProductionMonitoring: true,
      enableHealthEndpoints: true,
    });

    this.healthService = new HealthCheckService(
      app as any, // Cast to Express type
      this.monitoringService.getSystemMonitor(),
      this.monitoringService.getMetricsCollector(),
      { enableHealthEndpoints: true }
    );
  }

  /**
   * Initialize monitoring with application dependencies
   */
  public initialize(
    redis: Redis,
    database: Pool,
    queues: Queue[],
    workers: Worker[]
  ): void {
    try {
      // Initialize monitoring service
      this.monitoringService.initialize(redis, database, queues, workers);

      // Setup custom performance tracking
      this.setupPerformanceTracking();

      // Setup error tracking
      this.setupErrorTracking();

      // Setup log aggregation
      this.setupLogAggregation();

      // Register monitoring endpoints
      this.registerMonitoringEndpoints();

      // Start monitoring
      this.monitoringService.start();

      this.isInitialized = true;
      console.log('✅ Monitoring system successfully integrated');

    } catch (error) {
      console.error('❌ Failed to initialize monitoring system:', error);
      throw error;
    }
  }

  /**
   * Setup performance tracking for application operations
   */
  private setupPerformanceTracking(): void {
    const metricsCollector = this.monitoringService.getMetricsCollector();
    if (!metricsCollector) return;

    // Track API operations
    this.app.use((req, res, next) => {
      const startTime = Date.now();

      res.on('finish', () => {
        const duration = Date.now() - startTime;
        const success = res.statusCode < 400;

        metricsCollector!.recordHttpOperation(
          req.method,
          req.path,
          duration,
          res.statusCode,
          success
        );
      });

      next();
    });

    // Track database operations
    const originalQuery = (this.monitoringService as any).database?.query;
    if (originalQuery) {
      (this.monitoringService as any).database.query = async (...args: any[]) => {
        const startTime = Date.now();
        try {
          const result = await originalQuery.apply((this.monitoringService as any).database, args);
          const duration = Date.now() - startTime;

          metricsCollector!.recordDatabaseOperation(
            'query',
            args[0]?.split(' ')[0]?.toLowerCase() || 'unknown',
            duration,
            true
          );

          return result;
        } catch (error) {
          const duration = Date.now() - startTime;
          metricsCollector!.recordDatabaseOperation(
            'query',
            args[0]?.split(' ')[0]?.toLowerCase() || 'unknown',
            duration,
            false,
            (error as Error).message
          );
          throw error;
        }
      };
    }
  }

  /**
   * Setup error tracking
   */
  private setupErrorTracking(): void {
    const productionMonitor = this.monitoringService.getProductionMonitor();
    if (!productionMonitor) return;

    // Handle uncaught exceptions
    process.on('uncaughtException', (error) => {
      productionMonitor!.addErrorEvent({
        component: 'system',
        operation: 'uncaughtException',
        error: {
          type: error.constructor.name,
          message: error.message,
          stack: error.stack,
        },
        context: {},
        severity: 'critical',
        handled: false,
      });
    });

    // Handle unhandled promise rejections
    process.on('unhandledRejection', (reason, promise) => {
      productionMonitor!.addErrorEvent({
        component: 'system',
        operation: 'unhandledRejection',
        error: {
          type: 'UnhandledRejection',
          message: String(reason),
          stack: '',
        },
        context: { promise },
        severity: 'high',
        handled: false,
      });
    });

    // Handle application errors
    this.app.use((error: any, req: express.Request, res: express.Response, next: express.NextFunction) => {
      productionMonitor!.addErrorEvent({
        component: 'application',
        operation: 'http_error',
        error: {
          type: error.constructor.name,
          message: error.message,
          stack: error.stack,
        },
        context: { method: req.method, path: req.path, statusCode: res.statusCode },
        severity: 'medium',
        handled: true,
      });

      next(error);
    });
  }

  /**
   * Setup log aggregation
   */
  private setupLogAggregation(): void {
    const productionMonitor = this.monitoringService.getProductionMonitor();
    if (!productionMonitor) return;

    // Intercept console.log to route through our system
    const originalLog = console.log;
    const originalError = console.error;
    const originalWarn = console.warn;

    console.log = (...args: any[]) => {
      const message = args.map(arg =>
        typeof arg === 'object' ? JSON.stringify(arg) : String(arg)
      ).join(' ');

      productionMonitor!.addLogEntry({
        level: 'info',
        message,
        component: 'console',
        metadata: { originalArgs: args },
      });

      originalLog.apply(console, args);
    };

    console.error = (...args: any[]) => {
      const message = args.map(arg =>
        typeof arg === 'object' ? JSON.stringify(arg) : String(arg)
      ).join(' ');

      productionMonitor!.addLogEntry({
        level: 'error',
        message,
        component: 'console',
        metadata: { originalArgs: args },
      });

      originalError.apply(console, args);
    };

    console.warn = (...args: any[]) => {
      const message = args.map(arg =>
        typeof arg === 'object' ? JSON.stringify(arg) : String(arg)
      ).join(' ');

      productionMonitor!.addLogEntry({
        level: 'warn',
        message,
        component: 'console',
        metadata: { originalArgs: args },
      });

      originalWarn.apply(console, args);
    };
  }

  /**
   * Register monitoring endpoints
   */
  private registerMonitoringEndpoints(): void {
    // Dashboard endpoint
    this.app.get('/monitoring/dashboard', (req, res) => {
      try {
        const dashboardData = this.monitoringService.getDashboardData();
        res.json({
          success: true,
          data: dashboardData,
          timestamp: Date.now(),
        });
      } catch (error) {
        res.status(500).json({
          success: false,
          error: (error as Error).message,
          timestamp: Date.now(),
        });
      }
    });

    // System health endpoint
    this.app.get('/monitoring/health', (req, res) => {
      try {
        const health = this.monitoringService.getSystemHealth();
        res.json({
          success: true,
          data: health,
          timestamp: Date.now(),
        });
      } catch (error) {
        res.status(500).json({
          success: false,
          error: (error as Error).message,
          timestamp: Date.now(),
        });
      }
    });

    // Alerts endpoint
    this.app.get('/monitoring/alerts', (req, res) => {
      try {
        const alerts = this.monitoringService.getAlertSummary();
        res.json({
          success: true,
          data: alerts,
          timestamp: Date.now(),
        });
      } catch (error) {
        res.status(500).json({
          success: false,
          error: (error as Error).message,
          timestamp: Date.now(),
        });
      }
    });

    // Performance metrics endpoint
    this.app.get('/monitoring/metrics', (req, res) => {
      try {
        const metrics = this.monitoringService.getPerformanceMetrics();
        res.json({
          success: true,
          data: metrics,
          timestamp: Date.now(),
        });
      } catch (error) {
        res.status(500).json({
          success: false,
          error: (error as Error).message,
          timestamp: Date.now(),
        });
      }
    });

    // Production metrics endpoint
    this.app.get('/monitoring/production', (req, res) => {
      try {
        const production = this.monitoringService.getProductionMetrics();
        res.json({
          success: true,
          data: production,
          timestamp: Date.now(),
        });
      } catch (error) {
        res.status(500).json({
          success: false,
          error: (error as Error).message,
          timestamp: Date.now(),
        });
      }
    });

    // Statistics endpoint
    this.app.get('/monitoring/stats', (req, res) => {
      try {
        const stats = this.monitoringService.getStatistics();
        res.json({
          success: true,
          data: stats,
          timestamp: Date.now(),
        });
      } catch (error) {
        res.status(500).json({
          success: false,
          error: (error as Error).message,
          timestamp: Date.now(),
        });
      }
    });

    // Export data endpoint
    this.app.get('/monitoring/export', (req, res) => {
      try {
        const format = req.query.format as 'json' | 'csv' || 'json';
        const data = this.monitoringService.exportData(format);

        if (format === 'csv') {
          res.setHeader('Content-Type', 'text/csv');
          res.setHeader('Content-Disposition', 'attachment; filename="monitoring-data.csv"');
        } else {
          res.setHeader('Content-Type', 'application/json');
        }

        res.send(data);
      } catch (error) {
        res.status(500).json({
          success: false,
          error: (error as Error).message,
          timestamp: Date.now(),
        });
      }
    });

    // WebSocket endpoint for real-time updates (would require socket.io or similar)
    (this.app as any).ws('/monitoring/realtime', (ws: any) => {
      console.log('WebSocket client connected to monitoring');

      // Send initial data
      const dashboardData = this.monitoringService.getDashboardData();
      ws.send(JSON.stringify({
        type: 'dashboard',
        data: dashboardData,
        timestamp: Date.now(),
      }));

      // Set up periodic updates
      const interval = setInterval(() => {
        const dashboardData = this.monitoringService.getDashboardData();
        ws.send(JSON.stringify({
          type: 'dashboard',
          data: dashboardData,
          timestamp: Date.now(),
        }));
      }, 5000); // Update every 5 seconds

      ws.on('close', () => {
        clearInterval(interval);
        console.log('WebSocket client disconnected from monitoring');
      });
    });

    console.log('📊 Monitoring endpoints registered');
  }

  /**
   * Get monitoring service instance
   */
  public getMonitoringService(): MonitoringService {
    return this.monitoringService;
  }

  /**
   * Check if monitoring is initialized
   */
  public isMonitoringInitialized(): boolean {
    return this.isInitialized;
  }

  /**
   * Graceful shutdown
   */
  public async shutdown(): Promise<void> {
    console.log('🛑 Shutting down monitoring system...');

    try {
      // Stop monitoring service
      this.monitoringService.stop();

      // Cleanup health service
      this.healthService.cleanup();

      console.log('✅ Monitoring system shutdown complete');
    } catch (error) {
      console.error('❌ Error during monitoring shutdown:', error);
      throw error;
    }
  }
}

// =============================================================================
// Export
// =============================================================================

export { MonitoringIntegration as default };
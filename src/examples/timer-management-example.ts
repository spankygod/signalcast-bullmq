/**
 * Timer Management System Integration Example
 *
 * Demonstrates how to use the comprehensive timer management system
 * across different components and scenarios.
 */

import { EventEmitter } from 'events';
import { getTimerManager, createTimer, createInterval, clearComponentTimers } from '../utils/timer-manager';
import { getTimerMonitor, startTimerMonitoring } from '../utils/timer-monitor';
import { createComponentLogger } from '../utils/logger';

const logger = createComponentLogger('timer-example');

// Example 1: Basic Timer Management
class BasicTimerExample {
  private componentId = 'basic-example';
  private timerManager = getTimerManager();

  start(): void {
    logger.info('Starting basic timer example');

    // Create a simple timeout
    const timeout = this.timerManager.setTimeout(
      () => {
        logger.info('Timeout executed');
      },
      2000,
      this.componentId,
      'simple-timeout'
    );

    // Create an interval
    const interval = this.timerManager.setInterval(
      () => {
        logger.debug('Interval tick');
      },
      1000,
      this.componentId,
      'heartbeat'
    );

    // Schedule cleanup
    this.timerManager.setTimeout(
      () => {
        logger.info('Cleaning up basic example');
        this.timerManager.clearInterval(interval);
      },
      10000,
      this.componentId,
      'cleanup'
    );
  }

  stop(): void {
    logger.info('Stopping basic timer example');
    this.timerManager.clearComponentTimers(this.componentId);
  }
}

// Example 2: WebSocket-like Component with Multiple Timers
class WebSocketComponent extends EventEmitter {
  private componentId = 'websocket-sim';
  private timerManager = getTimerManager();
  private isConnected = false;
  private messageQueue: any[] = [];
  private batchFlushTimer: any = null;
  private heartbeatTimer: any = null;
  private reconnectTimer: any = null;

  connect(): void {
    logger.info('Simulating WebSocket connection');

    this.isConnected = true;

    // Start heartbeat
    this.heartbeatTimer = this.timerManager.setInterval(
      () => {
        if (this.isConnected) {
          logger.debug('WebSocket heartbeat');
          this.emit('heartbeat');
        }
      },
      30000,
      this.componentId,
      'heartbeat'
    );

    // Process message queue
    this.processMessageQueue();

    this.emit('connected');
  }

  disconnect(): void {
    logger.info('Simulating WebSocket disconnection');

    this.isConnected = false;

    // Clear all timers
    if (this.heartbeatTimer) {
      this.timerManager.clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }

    if (this.reconnectTimer) {
      this.timerManager.clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    if (this.batchFlushTimer) {
      this.timerManager.clearTimeout(this.batchFlushTimer);
      this.batchFlushTimer = null;
    }

    // Alternative: clear all component timers at once
    // this.timerManager.clearComponentTimers(this.componentId);

    this.emit('disconnected');
  }

  sendMessage(message: any): void {
    this.messageQueue.push(message);

    // Batch flush timer
    if (!this.batchFlushTimer) {
      this.batchFlushTimer = this.timerManager.setTimeout(
        () => {
          this.flushMessageQueue();
        },
        100,
        this.componentId,
        'batch-flush'
      );
    }

    // Flush immediately if queue is full
    if (this.messageQueue.length >= 10) {
      this.flushMessageQueue();
    }
  }

  private processMessageQueue(): void {
    if (this.messageQueue.length > 0) {
      logger.info(`Processing ${this.messageQueue.length} queued messages`);
      this.messageQueue = [];
    }
  }

  private flushMessageQueue(): void {
    if (this.batchFlushTimer) {
      this.timerManager.clearTimeout(this.batchFlushTimer);
      this.batchFlushTimer = null;
    }

    this.processMessageQueue();
  }

  simulateReconnect(): void {
    logger.info('Simulating WebSocket reconnection');

    this.reconnectTimer = this.timerManager.setTimeout(
      () => {
        this.connect();
      },
      5000,
      this.componentId,
      'reconnect'
    );
  }

  // Demonstrate error handling
  simulateError(): void {
    this.timerManager.setTimeout(
      () => {
        throw new Error('Simulated timer error');
      },
      1000,
      this.componentId,
      'error-simulation'
    );
  }
}

// Example 3: Worker-like Component with Health Monitoring
class WorkerComponent extends EventEmitter {
  private componentId = 'worker-sim';
  private timerManager = getTimerManager();
  private isRunning = false;
  private healthCheckTimer: any = null;
  private metricsTimer: any = null;
  private jobCount = 0;

  start(): void {
    if (this.isRunning) {
      return;
    }

    this.isRunning = true;
    logger.info('Starting worker simulation');

    // Start health check timer
    this.healthCheckTimer = this.timerManager.setInterval(
      () => {
        this.performHealthCheck();
      },
      30000,
      this.componentId,
      'health-check'
    );

    // Start metrics collection
    this.metricsTimer = this.timerManager.setInterval(
      () => {
        this.collectMetrics();
      },
      60000,
      this.componentId,
      'metrics-collection'
    );

    // Simulate job processing
    this.timerManager.setInterval(
      () => {
        if (this.isRunning) {
          this.processJob();
        }
      },
      2000,
      this.componentId,
      'job-processing'
    );

    this.emit('started');
  }

  stop(): void {
    if (!this.isRunning) {
      return;
    }

    this.isRunning = false;
    logger.info('Stopping worker simulation');

    // Clear all timers using component cleanup
    this.timerManager.clearComponentTimers(this.componentId);

    this.emit('stopped');
  }

  private performHealthCheck(): void {
    const memoryUsage = process.memoryUsage();
    const stats = this.timerManager.getStats();

    logger.info('Health check completed', {
      context: {
        isRunning: this.isRunning,
        memoryUsage: Math.round(memoryUsage.heapUsed / 1024 / 1024) + 'MB',
        activeTimers: stats.metrics.activeCount,
        jobsProcessed: this.jobCount,
      },
    });

    // Emit health status
    this.emit('health-check', {
      status: 'healthy',
      memoryUsage,
      activeTimers: stats.metrics.activeCount,
    });
  }

  private collectMetrics(): void {
    logger.info('Metrics collected', {
      context: {
        jobsProcessed: this.jobCount,
        uptime: process.uptime(),
        componentId: this.componentId,
      },
    });

    this.emit('metrics', {
      jobsProcessed: this.jobCount,
      uptime: process.uptime(),
    });
  }

  private processJob(): void {
    this.jobCount++;
    logger.debug(`Processing job #${this.jobCount}`);

    // Simulate async job processing
    this.timerManager.setTimeout(
      () => {
        logger.debug(`Job #${this.jobCount} completed`);
      },
      Math.random() * 1000,
      this.componentId,
      `job-${this.jobCount}`
    );
  }
}

// Example 4: Demonstrating Timer Leak Detection
class TimerLeakExample {
  private componentId = 'leak-example';
  private timerManager = getTimerManager();

  createLeakyScenario(): void {
    logger.warn('Creating timer leak scenario for demonstration');

    // Create timers that are never cleared (simulating a leak)
    for (let i = 0; i < 15; i++) {
      this.timerManager.setTimeout(
        () => {
          logger.debug(`Leaky timer ${i} executed`);
        },
        10000 + (i * 1000), // Staggered execution
        this.componentId,
        `leaky-timer-${i}`
      );
    }

    // Create some intervals that are never cleared
    for (let i = 0; i < 5; i++) {
      this.timerManager.setInterval(
        () => {
          logger.debug(`Leaky interval ${i} tick`);
        },
        2000 + (i * 500),
        this.componentId,
        `leaky-interval-${i}`
      );
    }
  }

  fixLeaks(): void {
    logger.info('Fixing timer leaks');
    this.timerManager.clearComponentTimers(this.componentId);
  }
}

// Example 5: Memory Pressure Simulation
class MemoryPressureExample {
  private componentId = 'memory-pressure';
  private timerManager = getTimerManager();

  simulateMemoryPressure(): void {
    logger.info('Simulating memory pressure scenario');

    // Create many timers to simulate memory pressure
    for (let i = 0; i < 100; i++) {
      this.timerManager.setTimeout(
        () => {
          // Simulate memory allocation
          const largeBuffer = new Array(1000).fill(0);
          logger.debug(`Memory pressure timer ${i} executed, buffer size: ${largeBuffer.length}`);
        },
        1000 + Math.random() * 5000,
        this.componentId,
        `memory-pressure-timer-${i}`
      );
    }
  }

  cleanup(): void {
    logger.info('Cleaning up memory pressure example');
    this.timerManager.clearComponentTimers(this.componentId);
  }
}

// Main demonstration function
async function runTimerManagementDemo(): Promise<void> {
  logger.info('Starting Timer Management System Demo');

  try {
    // Start timer monitoring
    const monitor = startTimerMonitoring({
      healthCheckInterval: 5000, // Check every 5 seconds
      alertThreshold: {
        maxActiveTimers: 50,
        maxTimerAge: 30000, // 30 seconds
        memoryUsageThreshold: 100 * 1024 * 1024, // 100MB
        errorRateThreshold: 0.1,
      },
      notifications: {
        enableConsole: true,
        enableMetrics: true,
        enableAlerts: true,
      },
    });

    logger.info('Timer monitoring started');

    // Example 1: Basic timers
    logger.info('=== Basic Timer Example ===');
    const basicExample = new BasicTimerExample();
    basicExample.start();

    // Example 2: WebSocket simulation
    logger.info('=== WebSocket Component Example ===');
    const wsComponent = new WebSocketComponent();
    wsComponent.connect();

    // Send some messages
    for (let i = 0; i < 5; i++) {
      wsComponent.sendMessage({ id: i, data: `Message ${i}` });
    }

    // Example 3: Worker simulation
    logger.info('=== Worker Component Example ===');
    const worker = new WorkerComponent();
    worker.start();

    // Listen to worker events
    worker.on('health-check', (health) => {
      logger.info('Worker health check result', { context: health });
    });

    worker.on('metrics', (metrics) => {
      logger.info('Worker metrics', { context: metrics });
    });

    // Example 4: Timer leak demonstration (after 10 seconds)
    setTimeout(() => {
      logger.info('=== Timer Leak Detection Example ===');
      const leakExample = new TimerLeakExample();
      leakExample.createLeakyScenario();

      // Fix leaks after 15 seconds
      setTimeout(() => {
        leakExample.fixLeaks();
      }, 15000);
    }, 10000);

    // Example 5: Memory pressure demonstration (after 20 seconds)
    setTimeout(() => {
      logger.info('=== Memory Pressure Example ===');
      const memoryExample = new MemoryPressureExample();
      memoryExample.simulateMemoryPressure();

      // Cleanup after 30 seconds
      setTimeout(() => {
        memoryExample.cleanup();
      }, 30000);
    }, 20000);

    // Monitor timer manager health
    const healthCheckInterval = setInterval(async () => {
      const health = await monitor.getHealthStatus();

      if (!health.overall.isHealthy) {
        logger.warn('Timer system unhealthy', {
          context: {
            issues: health.overall.alerts.active,
            recommendations: health.recommendations,
          },
        });
      }

      logger.info('Timer system health', {
        context: {
          activeTimers: health.overall.activeTimers,
          totalAlerts: health.overall.alerts.total,
          isHealthy: health.overall.isHealthy,
        },
      });
    }, 10000);

    // Cleanup after demo
    setTimeout(async () => {
      logger.info('=== Cleaning up demo ===');

      clearInterval(healthCheckInterval);

      // Stop all examples
      basicExample.stop();
      wsComponent.disconnect();
      worker.stop();

      // Get final statistics
      const finalStats = monitor.getMonitoringStats();
      logger.info('Final timer statistics', {
        context: finalStats,
      });

      // Shutdown monitor
      await monitor.shutdown();

      logger.info('Timer Management System Demo completed');
      process.exit(0);
    }, 60000); // Run demo for 1 minute

  } catch (error) {
    logger.error('Demo failed', error instanceof Error ? error : new Error(String(error)));
    process.exit(1);
  }
}

// Run the demo if this file is executed directly
if (require.main === module) {
  runTimerManagementDemo().catch((error) => {
    console.error('Demo execution failed:', error);
    process.exit(1);
  });
}

export {
  BasicTimerExample,
  WebSocketComponent,
  WorkerComponent,
  TimerLeakExample,
  MemoryPressureExample,
  runTimerManagementDemo,
};
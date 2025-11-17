/**
 * Comprehensive Backpressure Manager
 * Coordinates system-wide backpressure across multiple queues and resources
 * Provides centralized monitoring, control, and adaptive scaling
 */

import { EventEmitter } from 'events';
import { logger, createComponentLogger } from './logger';
import * as os from 'os';
import * as v8 from 'v8';

// =============================================================================
// Backpressure Types and Interfaces
// =============================================================================

export enum BackpressureLevel {
  LOW = 'LOW',
  MEDIUM = 'MEDIUM',
  HIGH = 'HIGH',
  CRITICAL = 'CRITICAL'
}

export enum ResourceType {
  MEMORY = 'MEMORY',
  CPU = 'CPU',
  REDIS = 'REDIS',
  QUEUE_DEPTH = 'QUEUE_DEPTH',
  THROUGHPUT = 'THROUGHPUT'
}

export interface ResourcePressure {
  type: ResourceType;
  current: number;
  threshold: number;
  unit: string;
  status: 'normal' | 'warning' | 'critical';
  timestamp: number;
}

export interface BackpressureAlert {
  id: string;
  level: BackpressureLevel;
  type: string;
  message: string;
  resource: ResourceType;
  value: number;
  threshold: number;
  timestamp: number;
  queueName?: string;
  recommendations: string[];
  actions: string[];
}

export interface SystemMetrics {
  memory: {
    used: number;
    total: number;
    percentage: number;
    heapUsed: number;
    heapTotal: number;
    external: number;
  };
  cpu: {
    usage: number;
    loadAverage: number[];
    cores: number;
  };
  redis: {
    connectedClients: number;
    usedMemory: number;
    maxMemory: number;
    keyspaceHits: number;
    keyspaceMisses: number;
  };
  queues: Array<{
    name: string;
    waiting: number;
    active: number;
    completed: number;
    failed: number;
    depth: number;
    throughput: number;
  }>;
}

export interface BackpressureConfig {
  enabled: boolean;
  checkInterval: number;
  alertCooldown: number;
  historySize: number;
  thresholds: {
    memory: { warning: number; critical: number };
    cpu: { warning: number; critical: number };
    queueDepth: { warning: number; critical: number };
    throughput: { warning: number; critical: number };
    redisMemory: { warning: number; critical: number };
  };
  scaling: {
    enabled: boolean;
    minWorkers: number;
    maxWorkers: number;
    scaleUpThreshold: number;
    scaleDownThreshold: number;
    cooldownPeriod: number;
  };
}

export interface QueueController {
  getName(): string;
  getBackpressureMetrics(): any;
  getCircuitBreakerState(): any;
  pause(): Promise<void>;
  resume(): Promise<void>;
  getQueueStats(): Promise<any>;
}

// =============================================================================
// Backpressure Manager Implementation
// =============================================================================

export class BackpressureManager extends EventEmitter {
  private config: BackpressureConfig;
  private logger = createComponentLogger('backpressure-manager');
  private isRunning = false;
  private monitoringTimer?: NodeJS.Timeout;
  private resourceHistory: Map<ResourceType, ResourcePressure[]> = new Map();
  private alerts: BackpressureAlert[] = [];
  private lastAlertTime: Map<string, number> = new Map();
  private queueControllers: Map<string, QueueController> = new Map();
  private currentLevel: BackpressureLevel = BackpressureLevel.LOW;
  private lastScalingTime = 0;
  private currentWorkers = 1;

  constructor(config?: Partial<BackpressureConfig>) {
    super();

    this.config = {
      enabled: true,
      checkInterval: 30000, // 30 seconds
      alertCooldown: 300000, // 5 minutes
      historySize: 100,
      thresholds: {
        memory: { warning: 75, critical: 90 },
        cpu: { warning: 70, critical: 85 },
        queueDepth: { warning: 1000, critical: 5000 },
        throughput: { warning: 5, critical: 2 }, // jobs per second
        redisMemory: { warning: 70, critical: 85 },
      },
      scaling: {
        enabled: true,
        minWorkers: 1,
        maxWorkers: 10,
        scaleUpThreshold: 0.7,
        scaleDownThreshold: 0.3,
        cooldownPeriod: 120000, // 2 minutes
      },
      ...config,
    };

    // Initialize history arrays
    Object.values(ResourceType).forEach(type => {
      this.resourceHistory.set(type, []);
    });

    this.logger.info('Backpressure Manager initialized', {
      context: { config: this.config },
    });
  }

  /**
   * Starts the backpressure monitoring system
   */
  async start(): Promise<void> {
    if (this.isRunning) {
      this.logger.warn('Backpressure Manager is already running');
      return;
    }

    this.isRunning = true;
    this.logger.info('Starting Backpressure Manager monitoring');

    this.monitoringTimer = setInterval(
      async () => {
        await this.performSystemCheck();
      },
      this.config.checkInterval
    );

    this.emit('started');
  }

  /**
   * Stops the backpressure monitoring system
   */
  async stop(): Promise<void> {
    if (!this.isRunning) {
      this.logger.warn('Backpressure Manager is not running');
      return;
    }

    this.isRunning = false;

    if (this.monitoringTimer) {
      clearInterval(this.monitoringTimer);
      this.monitoringTimer = undefined;
    }

    this.logger.info('Backpressure Manager stopped');
    this.emit('stopped');
  }

  /**
   * Registers a queue controller for monitoring
   */
  registerQueue(queueController: QueueController): void {
    const queueName = queueController.getName();
    this.queueControllers.set(queueName, queueController);

    this.logger.info('Queue registered for backpressure monitoring', {
      context: { queueName },
    });

    this.emit('queueRegistered', { queueName, controller: queueController });
  }

  /**
   * Unregisters a queue controller
   */
  unregisterQueue(queueName: string): void {
    if (this.queueControllers.delete(queueName)) {
      this.logger.info('Queue unregistered from backpressure monitoring', {
        context: { queueName },
      });

      this.emit('queueUnregistered', { queueName });
    }
  }

  /**
   * Performs comprehensive system check
   */
  private async performSystemCheck(): Promise<void> {
    try {
      const metrics = await this.collectSystemMetrics();
      const pressures = this.analyzeResourcePressure(metrics);
      const newLevel = this.calculateOverallBackpressureLevel(pressures);

      // Update history
      this.updateResourceHistory(pressures);

      // Check for alerts
      await this.checkForAlerts(pressures, metrics);

      // Handle level changes
      if (newLevel !== this.currentLevel) {
        await this.handleBackpressureLevelChange(this.currentLevel, newLevel);
        this.currentLevel = newLevel;
      }

      // Perform adaptive scaling if enabled
      if (this.config.scaling.enabled) {
        await this.performAdaptiveScaling(metrics, pressures);
      }

      // Emit metrics for monitoring
      this.emit('metrics', { metrics, pressures, level: newLevel });

    } catch (error) {
      this.logger.error('Error during system check', error instanceof Error ? error : new Error(String(error)));
      this.emit('error', error);
    }
  }

  /**
   * Collects comprehensive system metrics
   */
  private async collectSystemMetrics(): Promise<SystemMetrics> {
    const memUsage = process.memoryUsage();
    const v8Stats = v8.getHeapStatistics();
    const cpuUsage = process.cpuUsage();

    // Memory metrics
    const totalMemory = os.totalmem();
    const usedMemory = totalMemory - os.freemem();
    const memoryPercentage = (usedMemory / totalMemory) * 100;

    // CPU metrics
    const loadAverage = os.loadavg();
    const cores = os.cpus().length;
    const cpuUsagePercentage = (loadAverage[0] / cores) * 100;

    // Collect queue metrics
    const queueMetrics: SystemMetrics['queues'] = [];
    for (const [name, controller] of this.queueControllers) {
      try {
        const stats = await controller.getQueueStats();
        const backpressureMetrics = controller.getBackpressureMetrics();

        queueMetrics.push({
          name,
          waiting: stats.waiting,
          active: stats.active,
          completed: stats.completed,
          failed: stats.failed,
          depth: stats.waiting + stats.active,
          throughput: backpressureMetrics.throughputRate || 0,
        });
      } catch (error) {
        this.logger.error(`Failed to get stats for queue ${name}`, error instanceof Error ? error : new Error(String(error)));
      }
    }

    return {
      memory: {
        used: usedMemory,
        total: totalMemory,
        percentage: memoryPercentage,
        heapUsed: v8Stats.used_heap_size,
        heapTotal: v8Stats.total_heap_size,
        external: memUsage.external,
      },
      cpu: {
        usage: cpuUsagePercentage,
        loadAverage,
        cores,
      },
      redis: {
        // These would need to be populated by your Redis client
        connectedClients: 0,
        usedMemory: 0,
        maxMemory: 0,
        keyspaceHits: 0,
        keyspaceMisses: 0,
      },
      queues: queueMetrics,
    };
  }

  /**
   * Analyzes resource pressure levels
   */
  private analyzeResourcePressure(metrics: SystemMetrics): ResourcePressure[] {
    const pressures: ResourcePressure[] = [];

    // Memory pressure
    pressures.push({
      type: ResourceType.MEMORY,
      current: metrics.memory.percentage,
      threshold: this.config.thresholds.memory.critical,
      unit: '%',
      status: metrics.memory.percentage >= this.config.thresholds.memory.critical ? 'critical' :
               metrics.memory.percentage >= this.config.thresholds.memory.warning ? 'warning' : 'normal',
      timestamp: Date.now(),
    });

    // CPU pressure
    pressures.push({
      type: ResourceType.CPU,
      current: metrics.cpu.usage,
      threshold: this.config.thresholds.cpu.critical,
      unit: '%',
      status: metrics.cpu.usage >= this.config.thresholds.cpu.critical ? 'critical' :
               metrics.cpu.usage >= this.config.thresholds.cpu.warning ? 'warning' : 'normal',
      timestamp: Date.now(),
    });

    // Queue depth pressure
    const totalQueueDepth = metrics.queues.reduce((sum, queue) => sum + queue.depth, 0);
    pressures.push({
      type: ResourceType.QUEUE_DEPTH,
      current: totalQueueDepth,
      threshold: this.config.thresholds.queueDepth.critical,
      unit: 'jobs',
      status: totalQueueDepth >= this.config.thresholds.queueDepth.critical ? 'critical' :
               totalQueueDepth >= this.config.thresholds.queueDepth.warning ? 'warning' : 'normal',
      timestamp: Date.now(),
    });

    // Throughput pressure
    const avgThroughput = metrics.queues.reduce((sum, queue) => sum + queue.throughput, 0) / metrics.queues.length || 0;
    pressures.push({
      type: ResourceType.THROUGHPUT,
      current: avgThroughput,
      threshold: this.config.thresholds.throughput.critical,
      unit: 'jobs/sec',
      status: avgThroughput <= this.config.thresholds.throughput.critical ? 'critical' :
               avgThroughput <= this.config.thresholds.throughput.warning ? 'warning' : 'normal',
      timestamp: Date.now(),
    });

    return pressures;
  }

  /**
   * Calculates overall backpressure level
   */
  private calculateOverallBackpressureLevel(pressures: ResourcePressure[]): BackpressureLevel {
    const criticalCount = pressures.filter(p => p.status === 'critical').length;
    const warningCount = pressures.filter(p => p.status === 'warning').length;

    if (criticalCount >= 2) {
      return BackpressureLevel.CRITICAL;
    } else if (criticalCount >= 1 || warningCount >= 3) {
      return BackpressureLevel.HIGH;
    } else if (warningCount >= 1) {
      return BackpressureLevel.MEDIUM;
    } else {
      return BackpressureLevel.LOW;
    }
  }

  /**
   * Updates resource pressure history
   */
  private updateResourceHistory(pressures: ResourcePressure[]): void {
    pressures.forEach(pressure => {
      const history = this.resourceHistory.get(pressure.type)!;
      history.push(pressure);

      // Keep only recent history
      if (history.length > this.config.historySize) {
        history.shift();
      }
    });
  }

  /**
   * Checks for alert conditions and creates alerts if needed
   */
  private async checkForAlerts(pressures: ResourcePressure[], metrics: SystemMetrics): Promise<void> {
    const now = Date.now();

    for (const pressure of pressures) {
      if (pressure.status === 'normal') continue;

      const alertKey = `${pressure.type}_${pressure.status}`;
      const lastAlert = this.lastAlertTime.get(alertKey);

      // Check cooldown period
      if (lastAlert && (now - lastAlert) < this.config.alertCooldown) {
        continue;
      }

      const alert = this.createAlert(pressure, metrics);
      this.alerts.push(alert);
      this.lastAlertTime.set(alertKey, now);

      // Keep only recent alerts
      if (this.alerts.length > this.config.historySize) {
        this.alerts.shift();
      }

      this.logger.warn('Backpressure alert triggered', {
        context: {
          alertId: alert.id,
          level: alert.level,
          type: alert.type,
          message: alert.message,
          value: alert.value,
          threshold: alert.threshold,
        },
      });

      this.emit('alert', alert);
    }
  }

  /**
   * Creates a backpressure alert
   */
  private createAlert(pressure: ResourcePressure, metrics: SystemMetrics): BackpressureAlert {
    const level = pressure.status === 'critical' ? BackpressureLevel.HIGH : BackpressureLevel.MEDIUM;
    const alertId = `${pressure.type}_${Date.now()}`;

    let message = '';
    let recommendations: string[] = [];
    let actions: string[] = [];

    switch (pressure.type) {
      case ResourceType.MEMORY:
        message = `High memory usage: ${pressure.current.toFixed(1)}%`;
        recommendations = [
          'Check for memory leaks',
          'Optimize data processing',
          'Consider increasing memory allocation',
        ];
        actions = ['trigger-gc', 'scale-up', 'pause-low-priority'];
        break;

      case ResourceType.CPU:
        message = `High CPU usage: ${pressure.current.toFixed(1)}%`;
        recommendations = [
          'Optimize CPU-intensive operations',
          'Consider vertical scaling',
          'Check for infinite loops',
        ];
        actions = ['scale-up', 'optimize-workers'];
        break;

      case ResourceType.QUEUE_DEPTH:
        message = `High queue depth: ${pressure.current} jobs`;
        recommendations = [
          'Add more workers',
          'Optimize job processing time',
          'Check for bottlenecks',
        ];
        actions = ['scale-workers', 'pause-ingestion'];
        break;

      case ResourceType.THROUGHPUT:
        message = `Low throughput: ${pressure.current.toFixed(2)} jobs/sec`;
        recommendations = [
          'Investigate slow job processing',
          'Check for resource contention',
          'Optimize database queries',
        ];
        actions = ['optimize-processing', 'scale-workers'];
        break;
    }

    return {
      id: alertId,
      level,
      type: pressure.type,
      message,
      resource: pressure.type,
      value: pressure.current,
      threshold: pressure.threshold,
      timestamp: Date.now(),
      recommendations,
      actions,
    };
  }

  /**
   * Handles backpressure level changes
   */
  private async handleBackpressureLevelChange(
    oldLevel: BackpressureLevel,
    newLevel: BackpressureLevel
  ): Promise<void> {
    this.logger.info('Backpressure level changed', {
      context: { from: oldLevel, to: newLevel },
    });

    this.emit('levelChange', { from: oldLevel, to: newLevel });

    // Implement different strategies based on level
    switch (newLevel) {
      case BackpressureLevel.CRITICAL:
        await this.applyCriticalBackpressure();
        break;

      case BackpressureLevel.HIGH:
        await this.applyHighBackpressure();
        break;

      case BackpressureLevel.MEDIUM:
        await this.applyMediumBackpressure();
        break;

      case BackpressureLevel.LOW:
        await this.applyLowBackpressure();
        break;
    }
  }

  /**
   * Applies critical backpressure measures
   */
  private async applyCriticalBackpressure(): Promise<void> {
    this.logger.error('Applying CRITICAL backpressure measures');

    // Pause all non-essential queues
    for (const [name, controller] of this.queueControllers) {
      try {
        await controller.pause();
        this.logger.info(`Paused queue: ${name}`);
      } catch (error) {
        this.logger.error(`Failed to pause queue ${name}`, error instanceof Error ? error : new Error(String(error)));
      }
    }

    this.emit('criticalBackpressure', { action: 'all-queues-paused' });
  }

  /**
   * Applies high backpressure measures
   */
  private async applyHighBackpressure(): Promise<void> {
    this.logger.warn('Applying HIGH backpressure measures');

    // Implement rate limiting and priority processing
    this.emit('highBackpressure', { action: 'rate-limiting-enabled' });
  }

  /**
   * Applies medium backpressure measures
   */
  private async applyMediumBackpressure(): Promise<void> {
    this.logger.info('Applying MEDIUM backpressure measures');

    // Implement gentle throttling
    this.emit('mediumBackpressure', { action: 'gentle-throttling' });
  }

  /**
   * Applies low backpressure measures (normal operation)
   */
  private async applyLowBackpressure(): Promise<void> {
    this.logger.info('Applying LOW backpressure measures (normal operation)');

    // Resume all queues if they were paused
    for (const [name, controller] of this.queueControllers) {
      try {
        await controller.resume();
        this.logger.info(`Resumed queue: ${name}`);
      } catch (error) {
        this.logger.error(`Failed to resume queue ${name}`, error instanceof Error ? error : new Error(String(error)));
      }
    }

    this.emit('lowBackpressure', { action: 'normal-operation' });
  }

  /**
   * Performs adaptive scaling based on system metrics
   */
  private async performAdaptiveScaling(
    metrics: SystemMetrics,
    pressures: ResourcePressure[]
  ): Promise<void> {
    const now = Date.now();

    // Check cooldown period
    if (now - this.lastScalingTime < this.config.scaling.cooldownPeriod) {
      return;
    }

    // Calculate load score
    const loadScore = this.calculateLoadScore(pressures);
    const shouldScaleUp = loadScore >= this.config.scaling.scaleUpThreshold;
    const shouldScaleDown = loadScore <= this.config.scaling.scaleDownThreshold;

    if (shouldScaleUp && this.currentWorkers < this.config.scaling.maxWorkers) {
      await this.scaleUp();
      this.lastScalingTime = now;
    } else if (shouldScaleDown && this.currentWorkers > this.config.scaling.minWorkers) {
      await this.scaleDown();
      this.lastScalingTime = now;
    }
  }

  /**
   * Calculates system load score for scaling decisions
   */
  private calculateLoadScore(pressures: ResourcePressure[]): number {
    const memoryScore = Math.min(pressures.find(p => p.type === ResourceType.MEMORY)?.current || 0, 100) / 100;
    const cpuScore = Math.min(pressures.find(p => p.type === ResourceType.CPU)?.current || 0, 100) / 100;
    const queueScore = Math.min(
      (pressures.find(p => p.type === ResourceType.QUEUE_DEPTH)?.current || 0) / this.config.thresholds.queueDepth.critical,
      1
    );

    // Weighted average - memory and CPU are more important
    return (memoryScore * 0.4 + cpuScore * 0.4 + queueScore * 0.2);
  }

  /**
   * Scales up workers
   */
  private async scaleUp(): Promise<void> {
    this.currentWorkers++;
    this.logger.info('Scaling up workers', {
      context: { newCount: this.currentWorkers },
    });

    this.emit('scaleUp', { workers: this.currentWorkers });
  }

  /**
   * Scales down workers
   */
  private async scaleDown(): Promise<void> {
    this.currentWorkers--;
    this.logger.info('Scaling down workers', {
      context: { newCount: this.currentWorkers },
    });

    this.emit('scaleDown', { workers: this.currentWorkers });
  }

  // =============================================================================
  // Public API Methods
  // =============================================================================

  /**
   * Gets current backpressure level
   */
  getCurrentLevel(): BackpressureLevel {
    return this.currentLevel;
  }

  /**
   * Gets recent alerts
   */
  getAlerts(limit?: number): BackpressureAlert[] {
    return limit ? this.alerts.slice(-limit) : [...this.alerts];
  }

  /**
   * Gets resource pressure history
   */
  getResourceHistory(type?: ResourceType): ResourcePressure[] {
    if (type) {
      return [...(this.resourceHistory.get(type) || [])];
    }

    const allHistory: ResourcePressure[] = [];
    for (const history of this.resourceHistory.values()) {
      allHistory.push(...history);
    }
    return allHistory;
  }

  /**
   * Gets current system metrics
   */
  async getSystemMetrics(): Promise<SystemMetrics> {
    return await this.collectSystemMetrics();
  }

  /**
   * Manually triggers system check
   */
  async triggerSystemCheck(): Promise<void> {
    await this.performSystemCheck();
  }

  /**
   * Gets current configuration
   */
  getConfig(): BackpressureConfig {
    return { ...this.config };
  }

  /**
   * Updates configuration
   */
  updateConfig(newConfig: Partial<BackpressureConfig>): void {
    this.config = { ...this.config, ...newConfig };
    this.logger.info('Backpressure configuration updated', {
      context: { config: this.config },
    });

    this.emit('configUpdated', { config: this.config });
  }

  /**
   * Forces a specific backpressure level (for testing)
   */
  async forceBackpressureLevel(level: BackpressureLevel): Promise<void> {
    const oldLevel = this.currentLevel;
    this.currentLevel = level;
    await this.handleBackpressureLevelChange(oldLevel, level);
  }

  /**
   * Gets health status
   */
  getHealthStatus(): {
    healthy: boolean;
    level: BackpressureLevel;
    queueCount: number;
    recentAlerts: number;
    currentWorkers: number;
  } {
    const recentAlerts = this.alerts.filter(
      alert => Date.now() - alert.timestamp < 300000 // Last 5 minutes
    ).length;

    return {
      healthy: this.currentLevel === BackpressureLevel.LOW && recentAlerts === 0,
      level: this.currentLevel,
      queueCount: this.queueControllers.size,
      recentAlerts,
      currentWorkers: this.currentWorkers,
    };
  }
}

// =============================================================================
// Singleton Instance
// =============================================================================

export const backpressureManager = new BackpressureManager();

// =============================================================================
// Exports
// =============================================================================

export default {
  BackpressureManager,
  backpressureManager,
  BackpressureLevel,
  ResourceType,
};
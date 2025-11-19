/**
 * Enhanced Queue Health Monitoring System
 * Provides real-time health scoring, predictive analytics, and intelligent alerting
 * for comprehensive queue system monitoring and proactive issue detection
 */

import { EventEmitter } from 'events';
import { logger, createComponentLogger } from './logger';
import { backpressureManager, BackpressureLevel } from './backpressure-manager';
import { jobAdmissionController, JobPriority, JobCategory } from './job-admission-controller';

// =============================================================================
// Health Monitoring Types and Interfaces
// =============================================================================

export enum HealthScore {
  CRITICAL = 0,
  POOR = 1,
  FAIR = 2,
  GOOD = 3,
  EXCELLENT = 4
}

export enum AlertSeverity {
  INFO = 'INFO',
  WARNING = 'WARNING',
  ERROR = 'ERROR',
  CRITICAL = 'CRITICAL'
}

export interface HealthMetric {
  name: string;
  value: number;
  unit: string;
  threshold: {
    critical: number;
    warning: number;
    good: number;
  };
  weight: number; // Importance in overall health score (0-1)
  trend: 'improving' | 'stable' | 'degrading';
  timestamp: number;
}

export interface QueueHealthSnapshot {
  queueName: string;
  timestamp: number;
  overallScore: HealthScore;
  metrics: HealthMetric[];
  issues: HealthIssue[];
  recommendations: string[];
  predictions: HealthPrediction[];
  status: 'healthy' | 'warning' | 'critical' | 'recovering';
}

export interface HealthIssue {
  id: string;
  type: string;
  severity: AlertSeverity;
  message: string;
  metric: string;
  value: number;
  threshold: number;
  impact: string;
  recommendedActions: string[];
  firstDetected: number;
  lastDetected: number;
  occurrences: number;
}

export interface HealthPrediction {
  type: string;
  confidence: number; // 0-1
  timeframe: number; // milliseconds until predicted event
  description: string;
  impact: string;
  preventiveActions: string[];
}

export interface HealthAlert {
  id: string;
  queueName: string;
  severity: AlertSeverity;
  title: string;
  message: string;
  timestamp: number;
  metrics: HealthMetric[];
  resolved: boolean;
  resolvedAt?: number;
  acknowledged: boolean;
  acknowledgedAt?: number;
  acknowledgedBy?: string;
}

export interface MonitoringConfig {
  enabled: boolean;
  checkInterval: number; // milliseconds
  historyRetention: number; // milliseconds
  alertCooldown: number; // milliseconds
  predictionWindow: number; // milliseconds
  thresholds: {
    queueDepth: { critical: number; warning: number; good: number };
    processingTime: { critical: number; warning: number; good: number };
    errorRate: { critical: number; warning: number; good: number };
    throughput: { critical: number; warning: number; good: number };
    memoryUsage: { critical: number; warning: number; good: number };
    workerUtilization: { critical: number; warning: number; good: number };
    retryRate: { critical: number; warning: number; good: number };
  };
  alerting: {
    enabled: boolean;
    channels: Array<'log' | 'webhook' | 'email' | 'slack'>;
    webhookUrl?: string;
    emailRecipients?: string[];
    slackChannel?: string;
  };
  predictions: {
    enabled: boolean;
    modelType: 'linear' | 'exponential' | 'seasonal';
    confidence: number; // minimum confidence to generate prediction
  };
}

// =============================================================================
// Queue Health Monitor Implementation
// =============================================================================

export class QueueHealthMonitor extends EventEmitter {
  private config: MonitoringConfig;
  private logger = createComponentLogger('queue-health-monitor');
  private isRunning = false;
  private monitoringTimer?: NodeJS.Timeout;
  private healthHistory: Map<string, QueueHealthSnapshot[]> = new Map();
  private activeAlerts: Map<string, HealthAlert> = new Map();
  private resolvedAlerts: HealthAlert[] = [];
  private queueControllers: Map<string, any> = new Map(); // QueueController interface

  constructor(config?: Partial<MonitoringConfig>) {
    super();

    this.config = {
      enabled: true,
      checkInterval: 30000, // 30 seconds
      historyRetention: 86400000, // 24 hours
      alertCooldown: 300000, // 5 minutes
      predictionWindow: 3600000, // 1 hour
      thresholds: {
        queueDepth: { critical: 5000, warning: 2000, good: 500 },
        processingTime: { critical: 60000, warning: 30000, good: 10000 }, // milliseconds
        errorRate: { critical: 0.20, warning: 0.10, good: 0.02 }, // percentage
        throughput: { critical: 1, warning: 5, good: 20 }, // jobs per second
        memoryUsage: { critical: 90, warning: 75, good: 50 }, // percentage
        workerUtilization: { critical: 95, warning: 80, good: 60 }, // percentage
        retryRate: { critical: 0.30, warning: 0.15, good: 0.05 }, // percentage
      },
      alerting: {
        enabled: true,
        channels: ['log'],
      },
      predictions: {
        enabled: true,
        modelType: 'linear',
        confidence: 0.7,
      },
      ...config,
    };

    this.logger.info('Queue Health Monitor initialized', {
      context: { config: this.config },
    });
  }

  /**
   * Starts the health monitoring system
   */
  async start(): Promise<void> {
    if (this.isRunning) {
      this.logger.warn('Queue Health Monitor is already running');
      return;
    }

    this.isRunning = true;
    this.logger.info('Starting Queue Health Monitor');

    this.monitoringTimer = setInterval(
      async () => {
        await this.performHealthCheck();
      },
      this.config.checkInterval
    );

    this.emit('started');
  }

  /**
   * Stops the health monitoring system
   */
  async stop(): Promise<void> {
    if (!this.isRunning) {
      this.logger.warn('Queue Health Monitor is not running');
      return;
    }

    this.isRunning = false;

    if (this.monitoringTimer) {
      clearInterval(this.monitoringTimer);
      this.monitoringTimer = undefined;
    }

    this.logger.info('Queue Health Monitor stopped');
    this.emit('stopped');
  }

  /**
   * Registers a queue controller for monitoring
   */
  registerQueue(queueController: any): void {
    const queueName = queueController.getName();
    this.queueControllers.set(queueName, queueController);

    // Initialize history for this queue
    if (!this.healthHistory.has(queueName)) {
      this.healthHistory.set(queueName, []);
    }

    this.logger.info('Queue registered for health monitoring', {
      context: { queueName },
    });

    this.emit('queueRegistered', { queueName, controller: queueController });
  }

  /**
   * Unregisters a queue controller
   */
  unregisterQueue(queueName: string): void {
    if (this.queueControllers.delete(queueName)) {
      this.logger.info('Queue unregistered from health monitoring', {
        context: { queueName },
      });

      this.emit('queueUnregistered', { queueName });
    }
  }

  /**
   * Performs comprehensive health check for all registered queues
   */
  private async performHealthCheck(): Promise<void> {
    try {
      for (const [queueName, controller] of this.queueControllers) {
        await this.checkQueueHealth(queueName, controller);
      }

      // Clean up old data
      await this.performDataCleanup();

    } catch (error) {
      this.logger.error('Error during health check', error instanceof Error ? error : new Error(String(error)));
      this.emit('error', error);
    }
  }

  /**
   * Checks health of a specific queue
   */
  private async checkQueueHealth(queueName: string, controller: any): Promise<void> {
    try {
      const snapshot = await this.collectHealthSnapshot(queueName, controller);
      const healthScore = this.calculateOverallHealthScore(snapshot);

      snapshot.overallScore = healthScore;
      snapshot.status = this.determineHealthStatus(healthScore, snapshot);

      // Analyze trends and make predictions
      await this.analyzeTrendsAndPredictions(snapshot);

      // Check for issues and create alerts
      await this.checkForIssuesAndAlerts(snapshot);

      // Store health snapshot
      this.storeHealthSnapshot(queueName, snapshot);

      // Emit health update
      this.emit('healthUpdate', { queueName, snapshot });

    } catch (error) {
      this.logger.error(`Error checking health for queue ${queueName}`, error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Collects comprehensive health snapshot for a queue
   */
  private async collectHealthSnapshot(queueName: string, controller: any): Promise<QueueHealthSnapshot> {
    const timestamp = Date.now();

    try {
      // Get queue statistics
      const queueStats = await controller.getQueueStats();
      const backpressureMetrics = controller.getBackpressureMetrics?.() || {};
      const circuitBreakerState = controller.getCircuitBreakerState?.() || {};

      // Calculate derived metrics
      const totalJobs = queueStats.waiting + queueStats.active + queueStats.completed + queueStats.failed;
      const errorRate = totalJobs > 0 ? queueStats.failed / totalJobs : 0;
      const retryRate = backpressureMetrics.rejectedJobs ? backpressureMetrics.rejectedJobs / totalJobs : 0;
      const queueDepth = queueStats.waiting + queueStats.active;

      // Collect system metrics
      const memUsage = process.memoryUsage();
      const memoryUsage = (memUsage.heapUsed / memUsage.heapTotal) * 100;

      // Get worker metrics if available
      const workerCount = backpressureMetrics.currentWorkers || 1;
      const workerUtilization = workerCount > 0 ? (queueStats.active / workerCount) * 100 : 0;

      const metrics: HealthMetric[] = [
        {
          name: 'queueDepth',
          value: queueDepth,
          unit: 'jobs',
          threshold: this.config.thresholds.queueDepth,
          weight: 0.25,
          trend: 'stable', // Will be calculated in trend analysis
          timestamp,
        },
        {
          name: 'errorRate',
          value: errorRate * 100,
          unit: '%',
          threshold: this.config.thresholds.errorRate,
          weight: 0.20,
          trend: 'stable',
          timestamp,
        },
        {
          name: 'throughput',
          value: backpressureMetrics.throughputRate || 0,
          unit: 'jobs/sec',
          threshold: this.config.thresholds.throughput,
          weight: 0.15,
          trend: 'stable',
          timestamp,
        },
        {
          name: 'memoryUsage',
          value: memoryUsage,
          unit: '%',
          threshold: this.config.thresholds.memoryUsage,
          weight: 0.15,
          trend: 'stable',
          timestamp,
        },
        {
          name: 'workerUtilization',
          value: workerUtilization,
          unit: '%',
          threshold: this.config.thresholds.workerUtilization,
          weight: 0.15,
          trend: 'stable',
          timestamp,
        },
        {
          name: 'retryRate',
          value: retryRate * 100,
          unit: '%',
          threshold: this.config.thresholds.retryRate,
          weight: 0.10,
          trend: 'stable',
          timestamp,
        },
      ];

      return {
        queueName,
        timestamp,
        overallScore: HealthScore.GOOD, // Will be calculated
        metrics,
        issues: [],
        recommendations: [],
        predictions: [],
        status: 'healthy', // Will be determined
      };

    } catch (error) {
      this.logger.error(`Failed to collect health snapshot for queue ${queueName}`, error instanceof Error ? error : new Error(String(error)));

      // Return a snapshot indicating collection failure
      return {
        queueName,
        timestamp,
        overallScore: HealthScore.POOR,
        metrics: [],
        issues: [{
          id: `collection-failed-${timestamp}`,
          type: 'data-collection',
          severity: AlertSeverity.ERROR,
          message: 'Failed to collect health metrics',
          metric: 'collection',
          value: 0,
          threshold: 0,
          impact: 'Unable to assess queue health',
          recommendedActions: ['Check queue controller', 'Verify queue connectivity'],
          firstDetected: timestamp,
          lastDetected: timestamp,
          occurrences: 1,
        }],
        recommendations: ['Investigate data collection issues'],
        predictions: [],
        status: 'critical',
      };
    }
  }

  /**
   * Calculates overall health score from metrics
   */
  private calculateOverallHealthScore(snapshot: QueueHealthSnapshot): HealthScore {
    if (snapshot.metrics.length === 0) {
      return HealthScore.POOR;
    }

    let totalScore = 0;
    let totalWeight = 0;

    for (const metric of snapshot.metrics) {
      let metricScore: number;

      if (metric.value >= metric.threshold.critical) {
        metricScore = 0; // Critical
      } else if (metric.value >= metric.threshold.warning) {
        metricScore = 1; // Poor
      } else if (metric.value >= metric.threshold.good) {
        metricScore = 2; // Fair
      } else {
        metricScore = 4; // Excellent
      }

      // Apply trend adjustment
      const trendMultiplier = this.getTrendMultiplier(metric.trend);
      metricScore *= trendMultiplier;

      totalScore += metricScore * metric.weight;
      totalWeight += metric.weight;
    }

    if (totalWeight === 0) {
      return HealthScore.FAIR;
    }

    const averageScore = totalScore / totalWeight;

    // Convert to health score
    if (averageScore >= 3.5) {
      return HealthScore.EXCELLENT;
    } else if (averageScore >= 2.5) {
      return HealthScore.GOOD;
    } else if (averageScore >= 1.5) {
      return HealthScore.FAIR;
    } else if (averageScore >= 0.5) {
      return HealthScore.POOR;
    } else {
      return HealthScore.CRITICAL;
    }
  }

  /**
   * Gets trend multiplier for health score calculation
   */
  private getTrendMultiplier(trend: string): number {
    switch (trend) {
      case 'improving':
        return 1.1; // Boost score for improving trends
      case 'degrading':
        return 0.9; // Reduce score for degrading trends
      case 'stable':
      default:
        return 1.0;
    }
  }

  /**
   * Determines health status based on score and issues
   */
  private determineHealthStatus(score: HealthScore, snapshot: QueueHealthSnapshot): QueueHealthSnapshot['status'] {
    // Check for critical issues
    const hasCriticalIssues = snapshot.issues.some(issue => issue.severity === AlertSeverity.CRITICAL);
    if (hasCriticalIssues) {
      return 'critical';
    }

    // Check for error-level issues
    const hasErrorIssues = snapshot.issues.some(issue => issue.severity === AlertSeverity.ERROR);
    if (hasErrorIssues) {
      return 'warning';
    }

    // Determine status based on health score
    switch (score) {
      case HealthScore.EXCELLENT:
      case HealthScore.GOOD:
        return 'healthy';
      case HealthScore.FAIR:
        return 'warning';
      case HealthScore.POOR:
        return 'critical';
      case HealthScore.CRITICAL:
        return 'critical';
      default:
        return 'warning';
    }
  }

  /**
   * Analyzes trends and makes predictions
   */
  private async analyzeTrendsAndPredictions(snapshot: QueueHealthSnapshot): Promise<void> {
    if (!this.config.predictions.enabled) {
      return;
    }

    const history = this.healthHistory.get(snapshot.queueName) || [];
    if (history.length < 5) {
      return; // Not enough data for predictions
    }

    // Analyze trends for each metric
    for (const metric of snapshot.metrics) {
      metric.trend = this.calculateMetricTrend(metric.name, history);
    }

    // Generate predictions
    snapshot.predictions = await this.generatePredictions(snapshot);
  }

  /**
   * Calculates trend for a specific metric
   */
  private calculateMetricTrend(metricName: string, history: QueueHealthSnapshot[]): 'improving' | 'stable' | 'degrading' {
    const recentValues = history
      .slice(-10) // Last 10 snapshots
      .map(snapshot => snapshot.metrics.find(m => m.name === metricName)?.value)
      .filter(value => value !== undefined) as number[];

    if (recentValues.length < 3) {
      return 'stable';
    }

    // Simple linear trend analysis
    const firstHalf = recentValues.slice(0, Math.floor(recentValues.length / 2));
    const secondHalf = recentValues.slice(Math.floor(recentValues.length / 2));

    const firstAvg = firstHalf.reduce((a, b) => a + b, 0) / firstHalf.length;
    const secondAvg = secondHalf.reduce((a, b) => a + b, 0) / secondHalf.length;

    const change = (secondAvg - firstAvg) / firstAvg;

    if (change > 0.1) {
      return 'improving'; // Values decreasing (better for most metrics)
    } else if (change < -0.1) {
      return 'degrading'; // Values increasing (worse for most metrics)
    } else {
      return 'stable';
    }
  }

  /**
   * Generates health predictions
   */
  private async generatePredictions(snapshot: QueueHealthSnapshot): Promise<HealthPrediction[]> {
    const predictions: HealthPrediction[] = [];
    const history = this.healthHistory.get(snapshot.queueName) || [];

    // Predict queue overflow
    const queueDepthMetric = snapshot.metrics.find(m => m.name === 'queueDepth');
    if (queueDepthMetric) {
      const prediction = this.predictQueueOverflow(queueDepthMetric, history);
      if (prediction) {
        predictions.push(prediction);
      }
    }

    // Predict performance degradation
    const throughputMetric = snapshot.metrics.find(m => m.name === 'throughput');
    if (throughputMetric) {
      const prediction = this.predictPerformanceDegradation(throughputMetric, history);
      if (prediction) {
        predictions.push(prediction);
      }
    }

    // Predict memory exhaustion
    const memoryMetric = snapshot.metrics.find(m => m.name === 'memoryUsage');
    if (memoryMetric) {
      const prediction = this.predictMemoryExhaustion(memoryMetric, history);
      if (prediction) {
        predictions.push(prediction);
      }
    }

    return predictions;
  }

  /**
   * Predicts potential queue overflow
   */
  private predictQueueOverflow(metric: HealthMetric, history: QueueHealthSnapshot[]): HealthPrediction | null {
    if (metric.value >= metric.threshold.warning) {
      const trend = this.calculateMetricTrend('queueDepth', history);

      if (trend === 'degrading') {
        const timeToCritical = this.estimateTimeToThreshold(metric, metric.threshold.critical, trend);

        if (timeToCritical && timeToCritical < this.config.predictionWindow) {
          return {
            type: 'queue-overflow',
            confidence: 0.8,
            timeframe: timeToCritical,
            description: `Queue depth predicted to reach critical level (${metric.threshold.critical} jobs) in ${Math.round(timeToCritical / 60000)} minutes`,
            impact: 'Job processing will be severely impacted or stopped',
            preventiveActions: [
              'Scale up workers',
              'Implement job prioritization',
              'Consider job throttling',
              'Alert operations team'
            ],
          };
        }
      }
    }

    return null;
  }

  /**
   * Predicts performance degradation
   */
  private predictPerformanceDegradation(metric: HealthMetric, history: QueueHealthSnapshot[]): HealthPrediction | null {
    if (metric.value <= metric.threshold.warning) {
      const trend = this.calculateMetricTrend('throughput', history);

      if (trend === 'degrading') {
        const timeToCritical = this.estimateTimeToThreshold(metric, metric.threshold.critical, trend);

        if (timeToCritical && timeToCritical < this.config.predictionWindow) {
          return {
            type: 'performance-degradation',
            confidence: 0.75,
            timeframe: timeToCritical,
            description: `Throughput predicted to drop to critical level (${metric.threshold.critical} jobs/sec) in ${Math.round(timeToCritical / 60000)} minutes`,
            impact: 'System performance will be severely degraded',
            preventiveActions: [
              'Investigate processing bottlenecks',
              'Optimize job processing logic',
              'Check resource utilization',
              'Consider database optimization'
            ],
          };
        }
      }
    }

    return null;
  }

  /**
   * Predicts memory exhaustion
   */
  private predictMemoryExhaustion(metric: HealthMetric, history: QueueHealthSnapshot[]): HealthPrediction | null {
    if (metric.value >= metric.threshold.warning) {
      const trend = this.calculateMetricTrend('memoryUsage', history);

      if (trend === 'degrading') {
        const timeToCritical = this.estimateTimeToThreshold(metric, metric.threshold.critical, trend);

        if (timeToCritical && timeToCritical < this.config.predictionWindow) {
          return {
            type: 'memory-exhaustion',
            confidence: 0.85,
            timeframe: timeToCritical,
            description: `Memory usage predicted to reach critical level (${metric.threshold.critical}%) in ${Math.round(timeToCritical / 60000)} minutes`,
            impact: 'Application may crash or become unresponsive',
            preventiveActions: [
              'Investigate memory leaks',
              'Implement memory optimization',
              'Consider increasing memory allocation',
              'Restart application if necessary'
            ],
          };
        }
      }
    }

    return null;
  }

  /**
   * Estimates time to reach a threshold based on current trend
   */
  private estimateTimeToThreshold(
    metric: HealthMetric,
    threshold: number,
    trend: 'improving' | 'stable' | 'degrading'
  ): number | null {
    if (trend === 'stable') {
      return null; // No change expected
    }

    const currentValue = metric.value;
    const difference = threshold - currentValue;

    if (difference === 0) {
      return 0; // Already at threshold
    }

    // Estimate rate of change based on recent history
    // This is a simplified calculation - in production, you'd use more sophisticated time series analysis
    const rateOfChange = Math.abs(difference) * 0.1; // Assume 10% change per check interval
    const timeToThreshold = Math.abs(difference) / rateOfChange * this.config.checkInterval;

    return timeToThreshold;
  }

  /**
   * Checks for issues and creates alerts
   */
  private async checkForIssuesAndAlerts(snapshot: QueueHealthSnapshot): Promise<void> {
    const issues: HealthIssue[] = [];
    const now = Date.now();

    for (const metric of snapshot.metrics) {
      // Check for critical threshold violations
      if (metric.value >= metric.threshold.critical) {
        const issue = this.createHealthIssue(
          metric,
          AlertSeverity.CRITICAL,
          metric.threshold.critical
        );
        issues.push(issue);

        // Create alert if not recently created
        await this.createAlertIfNeeded(snapshot.queueName, issue);
      }
      // Check for warning threshold violations
      else if (metric.value >= metric.threshold.warning) {
        const issue = this.createHealthIssue(
          metric,
          AlertSeverity.WARNING,
          metric.threshold.warning
        );
        issues.push(issue);

        // Create alert for significant warnings
        if (metric.value >= metric.threshold.warning * 1.5) {
          await this.createAlertIfNeeded(snapshot.queueName, issue);
        }
      }
    }

    snapshot.issues = issues;
    snapshot.recommendations = this.generateRecommendations(issues);
  }

  /**
   * Creates a health issue from a metric
   */
  private createHealthIssue(
    metric: HealthMetric,
    severity: AlertSeverity,
    threshold: number
  ): HealthIssue {
    const issueId = `${metric.name}-${Date.now()}`;

    return {
      id: issueId,
      type: metric.name,
      severity,
      message: `${metric.name} is ${severity.toLowerCase()}: ${metric.value.toFixed(2)}${metric.unit} (threshold: ${threshold}${metric.unit})`,
      metric: metric.name,
      value: metric.value,
      threshold,
      impact: this.getIssueImpact(metric.name, severity),
      recommendedActions: this.getRecommendedActions(metric.name, severity),
      firstDetected: Date.now(),
      lastDetected: Date.now(),
      occurrences: 1,
    };
  }

  /**
   * Gets impact description for an issue
   */
  private getIssueImpact(metricName: string, severity: AlertSeverity): string {
    const impacts: Record<string, Record<AlertSeverity, string>> = {
      queueDepth: {
        [AlertSeverity.WARNING]: 'Increased job processing delays',
        [AlertSeverity.ERROR]: 'Significant processing delays',
        [AlertSeverity.CRITICAL]: 'System may become unresponsive',
        [AlertSeverity.INFO]: 'Queue depth monitoring active',
      },
      errorRate: {
        [AlertSeverity.INFO]: 'Error rate monitoring active',
        [AlertSeverity.WARNING]: 'Some jobs failing consistently',
        [AlertSeverity.ERROR]: 'High job failure rate affecting reliability',
        [AlertSeverity.CRITICAL]: 'System reliability severely compromised',
      },
      throughput: {
        [AlertSeverity.INFO]: 'Throughput monitoring active',
        [AlertSeverity.WARNING]: 'Reduced processing performance',
        [AlertSeverity.ERROR]: 'Poor system performance',
        [AlertSeverity.CRITICAL]: 'System barely processing jobs',
      },
      memoryUsage: {
        [AlertSeverity.INFO]: 'Memory usage monitoring active',
        [AlertSeverity.WARNING]: 'High memory consumption',
        [AlertSeverity.ERROR]: 'Very high memory usage - risk of instability',
        [AlertSeverity.CRITICAL]: 'Critical memory usage - imminent crash risk',
      },
      workerUtilization: {
        [AlertSeverity.INFO]: 'Worker utilization monitoring active',
        [AlertSeverity.WARNING]: 'Workers heavily utilized',
        [AlertSeverity.ERROR]: 'Workers overloaded - performance degradation',
        [AlertSeverity.CRITICAL]: 'Workers saturated - system failure imminent',
      },
      retryRate: {
        [AlertSeverity.WARNING]: 'Increased job retries',
        [AlertSeverity.ERROR]: 'High retry rate - resource waste',
        [AlertSeverity.CRITICAL]: 'Excessive retries - system overwhelmed',
        [AlertSeverity.INFO]: 'Retry rate monitoring active',
      },
    };

    return impacts[metricName]?.[severity] || 'System impact unknown';
  }

  /**
   * Gets recommended actions for an issue
   */
  private getRecommendedActions(metricName: string, severity: AlertSeverity): string[] {
    const actions: Record<string, Record<AlertSeverity, string[]>> = {
      queueDepth: {
        [AlertSeverity.INFO]: ['Continue monitoring queue depth'],
        [AlertSeverity.WARNING]: ['Monitor queue depth', 'Consider worker scaling'],
        [AlertSeverity.ERROR]: ['Scale up workers', 'Implement job prioritization'],
        [AlertSeverity.CRITICAL]: ['Immediate worker scaling', 'Pause non-critical jobs', 'Alert operations'],
      },
      errorRate: {
        [AlertSeverity.INFO]: ['Continue monitoring error rate'],
        [AlertSeverity.WARNING]: ['Investigate error patterns', 'Check job configurations'],
        [AlertSeverity.ERROR]: ['Analyze error logs', 'Review job logic', 'Check dependencies'],
        [AlertSeverity.CRITICAL]: ['Emergency investigation required', 'Consider rolling back changes'],
      },
      throughput: {
        [AlertSeverity.INFO]: ['Continue monitoring throughput'],
        [AlertSeverity.WARNING]: ['Optimize job processing', 'Check resource constraints'],
        [AlertSeverity.ERROR]: ['Profile job performance', 'Scale resources'],
        [AlertSeverity.CRITICAL]: ['Immediate performance optimization required'],
      },
      memoryUsage: {
        [AlertSeverity.INFO]: ['Continue monitoring memory usage'],
        [AlertSeverity.WARNING]: ['Monitor memory trends', 'Check for leaks'],
        [AlertSeverity.ERROR]: ['Investigate memory usage', 'Consider memory optimization'],
        [AlertSeverity.CRITICAL]: ['Immediate memory cleanup required', 'Consider restart'],
      },
      workerUtilization: {
        [AlertSeverity.INFO]: ['Continue monitoring worker utilization'],
        [AlertSeverity.WARNING]: ['Monitor worker performance', 'Consider scaling'],
        [AlertSeverity.ERROR]: ['Scale workers', 'Optimize job distribution'],
        [AlertSeverity.CRITICAL]: ['Emergency scaling required', 'Pause job submission'],
      },
      retryRate: {
        [AlertSeverity.WARNING]: ['Review retry logic', 'Check job configurations'],
        [AlertSeverity.ERROR]: ['Investigate retry causes', 'Optimize retry strategy'],
        [AlertSeverity.CRITICAL]: ['Disable automatic retries', 'Manual intervention required'],
        [AlertSeverity.INFO]: ['Continue monitoring retry patterns'],
      },
    };

    return actions[metricName]?.[severity] || ['Investigate the issue', 'Contact support team'];
  }

  /**
   * Creates alert if needed (based on cooldown)
   */
  private async createAlertIfNeeded(queueName: string, issue: HealthIssue): Promise<void> {
    if (!this.config.alerting.enabled) {
      return;
    }

    const alertKey = `${queueName}-${issue.type}`;
    const existingAlert = this.activeAlerts.get(alertKey);

    // Check cooldown period
    if (existingAlert && (Date.now() - existingAlert.timestamp) < this.config.alertCooldown) {
      return;
    }

    const alert: HealthAlert = {
      id: `alert-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
      queueName,
      severity: issue.severity,
      title: `${queueName}: ${issue.type} ${issue.severity}`,
      message: issue.message,
      timestamp: Date.now(),
      metrics: [], // Would be populated with relevant metrics
      resolved: false,
      acknowledged: false,
    };

    this.activeAlerts.set(alertKey, alert);

    this.logger.warn('Health alert created', {
      context: {
        alertId: alert.id,
        queueName,
        severity: alert.severity,
        title: alert.title,
        message: alert.message,
      },
    });

    // Send alert notifications
    await this.sendAlertNotifications(alert);

    // Emit alert event
    this.emit('alert', alert);
  }

  /**
   * Sends alert notifications through configured channels
   */
  private async sendAlertNotifications(alert: HealthAlert): Promise<void> {
    for (const channel of this.config.alerting.channels) {
      try {
        switch (channel) {
          case 'log':
            this.logger.error('Health Alert', {
              context: {
                alertId: alert.id,
                queueName: alert.queueName,
                severity: alert.severity,
                title: alert.title,
                message: alert.message,
              },
            });
            break;

          case 'webhook':
            if (this.config.alerting.webhookUrl) {
              await this.sendWebhookAlert(alert);
            }
            break;

          case 'email':
            // Email notification would be implemented here
            this.logger.info('Email alert notification would be sent', { context: { alertId: alert.id } });
            break;

          case 'slack':
            // Slack notification would be implemented here
            this.logger.info('Slack alert notification would be sent', { context: { alertId: alert.id } });
            break;
        }
      } catch (error) {
        this.logger.error(`Failed to send alert via ${channel}`, error instanceof Error ? error : new Error(String(error)));
      }
    }
  }

  /**
   * Sends webhook alert
   */
  private async sendWebhookAlert(alert: HealthAlert): Promise<void> {
    if (!this.config.alerting.webhookUrl) {
      return;
    }

    try {
      const response = await fetch(this.config.alerting.webhookUrl, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          alert,
          timestamp: Date.now(),
          source: 'queue-health-monitor',
        }),
      });

      if (!response.ok) {
        throw new Error(`Webhook request failed: ${response.status} ${response.statusText}`);
      }

    } catch (error) {
      this.logger.error('Failed to send webhook alert', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Generates recommendations based on issues
   */
  private generateRecommendations(issues: HealthIssue[]): string[] {
    const recommendations = new Set<string>();

    for (const issue of issues) {
      issue.recommendedActions.forEach(action => recommendations.add(action));
    }

    // Add general recommendations based on overall issue severity
    const criticalIssues = issues.filter(issue => issue.severity === AlertSeverity.CRITICAL);
    if (criticalIssues.length > 0) {
      recommendations.add('Immediate attention required - multiple critical issues detected');
    }

    const errorIssues = issues.filter(issue => issue.severity === AlertSeverity.ERROR);
    if (errorIssues.length > 2) {
      recommendations.add('Consider system restart - multiple error conditions detected');
    }

    return Array.from(recommendations);
  }

  /**
   * Stores health snapshot in history
   */
  private storeHealthSnapshot(queueName: string, snapshot: QueueHealthSnapshot): void {
    const history = this.healthHistory.get(queueName) || [];
    history.push(snapshot);

    // Keep only recent history within retention period
    const cutoff = Date.now() - this.config.historyRetention;
    const filteredHistory = history.filter(s => s.timestamp > cutoff);

    this.healthHistory.set(queueName, filteredHistory);
  }

  /**
   * Performs cleanup of old data
   */
  private async performDataCleanup(): Promise<void> {
    const cutoff = Date.now() - this.config.historyRetention;

    // Clean health history
    for (const [queueName, history] of this.healthHistory) {
      const filteredHistory = history.filter(snapshot => snapshot.timestamp > cutoff);
      this.healthHistory.set(queueName, filteredHistory);
    }

    // Clean resolved alerts (keep last 1000)
    if (this.resolvedAlerts.length > 1000) {
      this.resolvedAlerts = this.resolvedAlerts.slice(-1000);
    }
  }

  // =============================================================================
  // Public API Methods
  // =============================================================================

  /**
   * Gets current health status for all queues
   */
  async getHealthStatus(): Promise<Record<string, QueueHealthSnapshot>> {
    const status: Record<string, QueueHealthSnapshot> = {};

    for (const [queueName, controller] of this.queueControllers) {
      try {
        const snapshot = await this.collectHealthSnapshot(queueName, controller);
        status[queueName] = snapshot;
      } catch (error) {
        this.logger.error(`Failed to get health status for ${queueName}`, error instanceof Error ? error : new Error(String(error)));
      }
    }

    return status;
  }

  /**
   * Gets health history for a queue
   */
  getHealthHistory(queueName: string, limit?: number): QueueHealthSnapshot[] {
    const history = this.healthHistory.get(queueName) || [];
    const sortedHistory = [...history].sort((a, b) => b.timestamp - a.timestamp);
    return limit ? sortedHistory.slice(0, limit) : sortedHistory;
  }

  /**
   * Gets active alerts
   */
  getActiveAlerts(): HealthAlert[] {
    return Array.from(this.activeAlerts.values());
  }

  /**
   * Gets resolved alerts
   */
  getResolvedAlerts(limit?: number): HealthAlert[] {
    const sorted = [...this.resolvedAlerts].sort((a, b) => b.resolvedAt! - a.resolvedAt!);
    return limit ? sorted.slice(0, limit) : sorted;
  }

  /**
   * Acknowledges an alert
   */
  acknowledgeAlert(alertId: string, acknowledgedBy?: string): boolean {
    for (const alert of this.activeAlerts.values()) {
      if (alert.id === alertId) {
        alert.acknowledged = true;
        alert.acknowledgedAt = Date.now();
        alert.acknowledgedBy = acknowledgedBy;

        this.logger.info('Alert acknowledged', {
          context: { alertId, acknowledgedBy },
        });

        this.emit('alertAcknowledged', { alert, acknowledgedBy });
        return true;
      }
    }

    return false;
  }

  /**
   * Resolves an alert
   */
  resolveAlert(alertId: string): boolean {
    for (const [key, alert] of this.activeAlerts) {
      if (alert.id === alertId) {
        alert.resolved = true;
        alert.resolvedAt = Date.now();

        this.activeAlerts.delete(key);
        this.resolvedAlerts.push(alert);

        this.logger.info('Alert resolved', {
          context: { alertId },
        });

        this.emit('alertResolved', { alert });
        return true;
      }
    }

    return false;
  }

  /**
   * Gets monitoring configuration
   */
  getConfig(): MonitoringConfig {
    return { ...this.config };
  }

  /**
   * Updates monitoring configuration
   */
  updateConfig(newConfig: Partial<MonitoringConfig>): void {
    this.config = { ...this.config, ...newConfig };
    this.logger.info('Health monitoring configuration updated', {
      context: { config: this.config },
    });

    this.emit('configUpdated', { config: this.config });
  }

  /**
   * Triggers immediate health check for all queues
   */
  async triggerHealthCheck(): Promise<void> {
    await this.performHealthCheck();
  }

  /**
   * Gets overall system health summary
   */
  async getSystemHealthSummary(): Promise<{
    overallStatus: 'healthy' | 'warning' | 'critical';
    queueCount: number;
    healthyQueues: number;
    warningQueues: number;
    criticalQueues: number;
    activeAlerts: number;
    recentPredictions: number;
  }> {
    const healthStatus = await this.getHealthStatus();
    const queues = Object.values(healthStatus);

    const healthyQueues = queues.filter(q => q.status === 'healthy').length;
    const warningQueues = queues.filter(q => q.status === 'warning').length;
    const criticalQueues = queues.filter(q => q.status === 'critical').length;
    const activeAlerts = this.getActiveAlerts().length;

    const recentPredictions = queues.reduce((sum, queue) => sum + queue.predictions.length, 0);

    let overallStatus: 'healthy' | 'warning' | 'critical' = 'healthy';
    if (criticalQueues > 0 || activeAlerts > 0) {
      overallStatus = 'critical';
    } else if (warningQueues > 0) {
      overallStatus = 'warning';
    }

    return {
      overallStatus,
      queueCount: queues.length,
      healthyQueues,
      warningQueues,
      criticalQueues,
      activeAlerts,
      recentPredictions,
    };
  }
}

// =============================================================================
// Singleton Instance
// =============================================================================

export const queueHealthMonitor = new QueueHealthMonitor();

// =============================================================================
// Exports
// =============================================================================

export default {
  QueueHealthMonitor,
  queueHealthMonitor,
  HealthScore,
  AlertSeverity,
};
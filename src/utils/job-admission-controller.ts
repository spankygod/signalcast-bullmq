/**
 * Comprehensive Job Admission Control System
 * Provides intelligent job admission, prioritization, and rejection mechanisms
 * to prevent queue saturation and ensure system stability under load
 */

import { EventEmitter } from 'events';
import { logger, createComponentLogger } from './logger';
import { BackpressureLevel } from './backpressure-manager';

// =============================================================================
// Job Admission Control Types and Interfaces
// =============================================================================

export enum JobPriority {
  CRITICAL = 0,
  HIGH = 1,
  NORMAL = 2,
  LOW = 3,
  BULK = 4
}

export enum JobCategory {
  REAL_TIME = 'REAL_TIME',
  BATCH = 'BATCH',
  MAINTENANCE = 'MAINTENANCE',
  ANALYTICS = 'ANALYTICS',
  CLEANUP = 'CLEANUP'
}

export interface JobMetadata {
  id: string;
  type: string;
  category: JobCategory;
  priority: JobPriority;
  estimatedDuration: number; // milliseconds
  resourceWeight: number; // 1-10 scale
  retryCount?: number;
  maxRetries?: number;
  createdAt: number;
  submittedAt?: number;
  queueName?: string;
  userId?: string;
  sessionId?: string;
  tags?: string[];
}

export interface AdmissionPolicy {
  enabled: boolean;
  maxQueueDepth: number;
  maxJobsPerSecond: number;
  maxConcurrentJobs: number;
  priorityQuotas: Map<JobPriority, number>; // percentage of total capacity
  categoryQuotas: Map<JobCategory, number>; // percentage of total capacity
  rejectionThresholds: {
    queueDepth: number;
    processingLatency: number;
    errorRate: number;
    memoryUsage: number;
  };
  backpressureMultipliers: Map<BackpressureLevel, number>;
}

export interface AdmissionResult {
  admitted: boolean;
  reason: string;
  priority?: JobPriority;
  delay?: number;
  estimatedWaitTime?: number;
  queuePosition?: number;
  alternatives?: string[];
}

export interface QueueSnapshot {
  name: string;
  depth: number;
  active: number;
  waiting: number;
  completed: number;
  failed: number;
  averageProcessingTime: number;
  throughput: number;
  errorRate: number;
  memoryUsage: number;
  priorityDistribution: Map<JobPriority, number>;
  categoryDistribution: Map<JobCategory, number>;
}

export interface AdmissionMetrics {
  totalSubmitted: number;
  totalAdmitted: number;
  totalRejected: number;
  totalDelayed: number;
  admissionRate: number;
  rejectionRate: number;
  averageDelay: number;
  priorityStats: Map<JobPriority, {
    submitted: number;
    admitted: number;
    rejected: number;
    averageWaitTime: number;
  }>;
  categoryStats: Map<JobCategory, {
    submitted: number;
    admitted: number;
    rejected: number;
    averageWaitTime: number;
  }>;
  rejectionReasons: Map<string, number>;
  systemLoad: {
    memoryUsage: number;
    cpuUsage: number;
    queueDepth: number;
    backpressureLevel: BackpressureLevel;
  };
}

// =============================================================================
// Job Admission Controller Implementation
// =============================================================================

export class JobAdmissionController extends EventEmitter {
  private policy: AdmissionPolicy;
  private logger = createComponentLogger('job-admission-controller');
  private queueSnapshots: Map<string, QueueSnapshot> = new Map();
  private metrics: AdmissionMetrics;
  private admissionHistory: Array<{
    timestamp: number;
    job: JobMetadata;
    result: AdmissionResult;
    queueState: QueueSnapshot;
  }> = [];
  private lastCleanupTime = 0;
  private isShuttingDown = false;

  constructor(policy?: Partial<AdmissionPolicy>) {
    super();

    this.policy = {
      enabled: true,
      maxQueueDepth: 10000,
      maxJobsPerSecond: 1000,
      maxConcurrentJobs: 100,
      priorityQuotas: new Map([
        [JobPriority.CRITICAL, 20], // 20% for critical jobs
        [JobPriority.HIGH, 30],    // 30% for high priority jobs
        [JobPriority.NORMAL, 40],  // 40% for normal jobs
        [JobPriority.LOW, 8],      // 8% for low priority jobs
        [JobPriority.BULK, 2],     // 2% for bulk jobs
      ]),
      categoryQuotas: new Map([
        [JobCategory.REAL_TIME, 50],    // 50% for real-time jobs
        [JobCategory.BATCH, 30],        // 30% for batch jobs
        [JobCategory.MAINTENANCE, 10],  // 10% for maintenance jobs
        [JobCategory.ANALYTICS, 7],     // 7% for analytics jobs
        [JobCategory.CLEANUP, 3],       // 3% for cleanup jobs
      ]),
      rejectionThresholds: {
        queueDepth: 8000,
        processingLatency: 30000, // 30 seconds
        errorRate: 0.15, // 15%
        memoryUsage: 85, // 85%
      },
      backpressureMultipliers: new Map([
        [BackpressureLevel.LOW, 1.0],
        [BackpressureLevel.MEDIUM, 0.7],
        [BackpressureLevel.HIGH, 0.4],
        [BackpressureLevel.CRITICAL, 0.1],
      ]),
      ...policy,
    };

    this.metrics = this.initializeMetrics();

    // Start periodic cleanup
    this.startPeriodicCleanup();

    this.logger.info('Job Admission Controller initialized', {
      context: { policy: this.policy },
    });
  }

  /**
   * Initializes admission metrics
   */
  private initializeMetrics(): AdmissionMetrics {
    const priorityStats = new Map();
    const categoryStats = new Map();

    Object.values(JobPriority).forEach(priority => {
      if (typeof priority === 'number') {
        priorityStats.set(priority, {
          submitted: 0,
          admitted: 0,
          rejected: 0,
          averageWaitTime: 0,
        });
      }
    });

    Object.values(JobCategory).forEach(category => {
      categoryStats.set(category, {
        submitted: 0,
        admitted: 0,
        rejected: 0,
        averageWaitTime: 0,
      });
    });

    return {
      totalSubmitted: 0,
      totalAdmitted: 0,
      totalRejected: 0,
      totalDelayed: 0,
      admissionRate: 0,
      rejectionRate: 0,
      averageDelay: 0,
      priorityStats,
      categoryStats,
      rejectionReasons: new Map(),
      systemLoad: {
        memoryUsage: 0,
        cpuUsage: 0,
        queueDepth: 0,
        backpressureLevel: BackpressureLevel.LOW,
      },
    };
  }

  /**
   * Evaluates job admission request
   */
  async evaluateAdmission(
    jobMetadata: JobMetadata,
    queueSnapshot: QueueSnapshot,
    backpressureLevel: BackpressureLevel
  ): Promise<AdmissionResult> {
    const startTime = Date.now();

    try {
      // Update job metadata with submission time
      jobMetadata.submittedAt = startTime;

      // Update metrics
      this.updateSubmissionMetrics(jobMetadata);

      // Check if admission control is enabled
      if (!this.policy.enabled) {
        return this.createAdmissionResult(true, 'Admission control disabled', jobMetadata);
      }

      // Perform admission checks in order of priority
      const checks = [
        () => this.checkSystemCapacity(jobMetadata, queueSnapshot, backpressureLevel),
        () => this.checkQueueCapacity(jobMetadata, queueSnapshot),
        () => this.checkPriorityQuotas(jobMetadata, queueSnapshot),
        () => this.checkCategoryQuotas(jobMetadata, queueSnapshot),
        () => this.checkRateLimiting(jobMetadata, queueSnapshot),
        () => this.checkResourceConstraints(jobMetadata, queueSnapshot),
        () => this.checkBackpressureImpact(jobMetadata, backpressureLevel),
      ];

      for (const check of checks) {
        const result = await check();
        if (!result.admitted) {
          this.updateRejectionMetrics(jobMetadata, result.reason);
          this.recordAdmissionDecision(jobMetadata, result, queueSnapshot);
          return result;
        }
      }

      // Job passed all checks - admit it
      const admissionResult = this.createAdmissionResult(true, 'All admission checks passed', jobMetadata);
      this.updateAdmissionMetrics(jobMetadata);
      this.recordAdmissionDecision(jobMetadata, admissionResult, queueSnapshot);

      return admissionResult;

    } catch (error) {
      this.logger.error('Error during admission evaluation', error instanceof Error ? error : new Error(String(error)));
      return {
        admitted: false,
        reason: 'Internal admission control error',
      };
    }
  }

  /**
   * Checks overall system capacity
   */
  private async checkSystemCapacity(
    jobMetadata: JobMetadata,
    queueSnapshot: QueueSnapshot,
    backpressureLevel: BackpressureLevel
  ): Promise<AdmissionResult> {
    const systemLoad = this.metrics.systemLoad;

    // Check memory usage
    if (systemLoad.memoryUsage > this.policy.rejectionThresholds.memoryUsage) {
      return {
        admitted: false,
        reason: 'System memory usage too high',
        alternatives: ['Try again later', 'Reduce job resource requirements'],
      };
    }

    // Check critical backpressure level
    if (backpressureLevel === BackpressureLevel.CRITICAL) {
      // Only allow critical jobs during critical backpressure
      if (jobMetadata.priority !== JobPriority.CRITICAL) {
        return {
          admitted: false,
          reason: 'System under critical load - only critical jobs allowed',
          alternatives: ['Upgrade job priority', 'Try again later'],
        };
      }
    }

    return { admitted: true, reason: 'System capacity check passed' };
  }

  /**
   * Checks queue-specific capacity constraints
   */
  private async checkQueueCapacity(
    jobMetadata: JobMetadata,
    queueSnapshot: QueueSnapshot
  ): Promise<AdmissionResult> {
    // Check maximum queue depth
    if (queueSnapshot.depth >= this.policy.maxQueueDepth) {
      return {
        admitted: false,
        reason: 'Queue at maximum capacity',
        alternatives: ['Try a different queue', 'Wait for queue to clear', 'Upgrade job priority'],
      };
    }

    // Check error rate
    if (queueSnapshot.errorRate > this.policy.rejectionThresholds.errorRate) {
      return {
        admitted: false,
        reason: 'Queue error rate too high',
        alternatives: ['Try again later', 'Contact system administrator'],
      };
    }

    // Check processing latency
    if (queueSnapshot.averageProcessingTime > this.policy.rejectionThresholds.processingLatency) {
      // Allow higher priority jobs even with high latency
      if (jobMetadata.priority <= JobPriority.HIGH) {
        return { admitted: true, reason: 'High priority job allowed despite high latency' };
      }

      return {
        admitted: false,
        reason: 'Queue processing latency too high',
        alternatives: ['Upgrade job priority', 'Try again later'],
      };
    }

    return { admitted: true, reason: 'Queue capacity check passed' };
  }

  /**
   * Checks priority-based quotas
   */
  private async checkPriorityQuotas(
    jobMetadata: JobMetadata,
    queueSnapshot: QueueSnapshot
  ): Promise<AdmissionResult> {
    const currentUsage = queueSnapshot.priorityDistribution.get(jobMetadata.priority) || 0;
    const quotaPercentage = this.policy.priorityQuotas.get(jobMetadata.priority) || 0;
    const quotaLimit = Math.floor((queueSnapshot.depth * quotaPercentage) / 100);

    // Allow critical jobs to exceed quotas
    if (jobMetadata.priority === JobPriority.CRITICAL) {
      return { admitted: true, reason: 'Critical job exempt from priority quotas' };
    }

    // Check if priority quota is exceeded
    if (currentUsage >= quotaLimit && quotaLimit > 0) {
      return {
        admitted: false,
        reason: `Priority quota exceeded for ${JobPriority[jobMetadata.priority]} jobs`,
        alternatives: ['Upgrade job priority', 'Try again later'],
      };
    }

    return { admitted: true, reason: 'Priority quota check passed' };
  }

  /**
   * Checks category-based quotas
   */
  private async checkCategoryQuotas(
    jobMetadata: JobMetadata,
    queueSnapshot: QueueSnapshot
  ): Promise<AdmissionResult> {
    const currentUsage = queueSnapshot.categoryDistribution.get(jobMetadata.category) || 0;
    const quotaPercentage = this.policy.categoryQuotas.get(jobMetadata.category) || 0;
    const quotaLimit = Math.floor((queueSnapshot.depth * quotaPercentage) / 100);

    // Allow real-time jobs to exceed quotas when necessary
    if (jobMetadata.category === JobCategory.REAL_TIME) {
      return { admitted: true, reason: 'Real-time job exempt from category quotas' };
    }

    // Check if category quota is exceeded
    if (currentUsage >= quotaLimit && quotaLimit > 0) {
      return {
        admitted: false,
        reason: `Category quota exceeded for ${jobMetadata.category} jobs`,
        alternatives: ['Change job category', 'Try again later'],
      };
    }

    return { admitted: true, reason: 'Category quota check passed' };
  }

  /**
   * Checks rate limiting constraints
   */
  private async checkRateLimiting(
    jobMetadata: JobMetadata,
    queueSnapshot: QueueSnapshot
  ): Promise<AdmissionResult> {
    // Calculate current submission rate
    const recentSubmissions = this.getRecentSubmissions(1000); // Last second
    const currentRate = recentSubmissions.length;

    if (currentRate >= this.policy.maxJobsPerSecond) {
      // Allow higher priority jobs during rate limit
      if (jobMetadata.priority <= JobPriority.HIGH) {
        return { admitted: true, reason: 'High priority job allowed during rate limit' };
      }

      return {
        admitted: false,
        reason: 'Job submission rate limit exceeded',
        alternatives: ['Upgrade job priority', 'Wait and retry'],
      };
    }

    return { admitted: true, reason: 'Rate limit check passed' };
  }

  /**
   * Checks resource constraints based on job metadata
   */
  private async checkResourceConstraints(
    jobMetadata: JobMetadata,
    queueSnapshot: QueueSnapshot
  ): Promise<AdmissionResult> {
    // Check job resource weight against system load
    const systemLoad = this.metrics.systemLoad;
    const adjustedWeight = jobMetadata.resourceWeight * (systemLoad.memoryUsage / 100);

    // High resource weight jobs may be rejected under high load
    if (adjustedWeight > 8 && systemLoad.memoryUsage > 70) {
      // Allow critical jobs regardless of resource requirements
      if (jobMetadata.priority === JobPriority.CRITICAL) {
        return { admitted: true, reason: 'Critical job allowed despite high resource requirements' };
      }

      return {
        admitted: false,
        reason: 'Job resource requirements too high for current system load',
        alternatives: ['Reduce job resource requirements', 'Upgrade job priority', 'Try again later'],
      };
    }

    return { admitted: true, reason: 'Resource constraint check passed' };
  }

  /**
   * Checks backpressure impact on job admission
   */
  private async checkBackpressureImpact(
    jobMetadata: JobMetadata,
    backpressureLevel: BackpressureLevel
  ): Promise<AdmissionResult> {
    const multiplier = this.policy.backpressureMultipliers.get(backpressureLevel) || 1.0;

    // Apply backpressure-based admission probability
    if (Math.random() > multiplier) {
      return {
        admitted: false,
        reason: `Backpressure admission control (level: ${backpressureLevel})`,
        alternatives: ['Upgrade job priority', 'Try again later'],
      };
    }

    // Add delay for jobs admitted under backpressure
    const delay = this.calculateBackpressureDelay(jobMetadata, backpressureLevel);

    return {
      admitted: true,
      reason: `Admitted under ${backpressureLevel} backpressure`,
      delay: delay > 0 ? delay : undefined,
    };
  }

  /**
   * Calculates delay for jobs admitted under backpressure
   */
  private calculateBackpressureDelay(jobMetadata: JobMetadata, backpressureLevel: BackpressureLevel): number {
    const baseDelays = {
      [BackpressureLevel.LOW]: 0,
      [BackpressureLevel.MEDIUM]: 1000,  // 1 second
      [BackpressureLevel.HIGH]: 5000,    // 5 seconds
      [BackpressureLevel.CRITICAL]: 15000, // 15 seconds
    };

    const baseDelay = baseDelays[backpressureLevel] || 0;

    // Adjust delay based on job priority (higher priority = less delay)
    const priorityMultiplier = Math.max(0.1, 1 - (jobMetadata.priority * 0.2));

    // Adjust delay based on job resource weight
    const resourceMultiplier = Math.max(0.5, jobMetadata.resourceWeight / 5);

    return Math.floor(baseDelay * priorityMultiplier * resourceMultiplier);
  }

  /**
   * Creates admission result object
   */
  private createAdmissionResult(
    admitted: boolean,
    reason: string,
    jobMetadata: JobMetadata,
    delay?: number,
    estimatedWaitTime?: number
  ): AdmissionResult {
    return {
      admitted,
      reason,
      priority: jobMetadata.priority,
      delay,
      estimatedWaitTime,
      alternatives: admitted ? undefined : ['Try again later', 'Upgrade job priority'],
    };
  }

  /**
   * Updates queue snapshot
   */
  updateQueueSnapshot(queueSnapshot: QueueSnapshot): void {
    this.queueSnapshots.set(queueSnapshot.name, queueSnapshot);

    // Update system load metrics
    this.updateSystemLoadMetrics(queueSnapshot);
  }

  /**
   * Updates system load metrics
   */
  private updateSystemLoadMetrics(queueSnapshot: QueueSnapshot): void {
    // Update memory usage
    const memUsage = process.memoryUsage();
    this.metrics.systemLoad.memoryUsage = (memUsage.heapUsed / memUsage.heapTotal) * 100;

    // Calculate total queue depth across all queues
    let totalDepth = 0;
    for (const snapshot of this.queueSnapshots.values()) {
      totalDepth += snapshot.depth;
    }
    this.metrics.systemLoad.queueDepth = totalDepth;

    // Update queue-specific metrics
    this.metrics.totalAdmitted = queueSnapshot.completed;
    this.metrics.totalRejected = queueSnapshot.failed;
  }

  /**
   * Gets recent submissions within time window
   */
  private getRecentSubmissions(timeWindowMs: number): Array<{ timestamp: number; job: JobMetadata }> {
    const cutoff = Date.now() - timeWindowMs;
    return this.admissionHistory
      .filter(entry => entry.timestamp > cutoff)
      .map(entry => ({ timestamp: entry.timestamp, job: entry.job }));
  }

  /**
   * Updates submission metrics
   */
  private updateSubmissionMetrics(jobMetadata: JobMetadata): void {
    this.metrics.totalSubmitted++;

    // Update priority stats
    const priorityStats = this.metrics.priorityStats.get(jobMetadata.priority);
    if (priorityStats) {
      priorityStats.submitted++;
    }

    // Update category stats
    const categoryStats = this.metrics.categoryStats.get(jobMetadata.category);
    if (categoryStats) {
      categoryStats.submitted++;
    }
  }

  /**
   * Updates admission metrics
   */
  private updateAdmissionMetrics(jobMetadata: JobMetadata): void {
    this.metrics.totalAdmitted++;

    // Update priority stats
    const priorityStats = this.metrics.priorityStats.get(jobMetadata.priority);
    if (priorityStats) {
      priorityStats.admitted++;
    }

    // Update category stats
    const categoryStats = this.metrics.categoryStats.get(jobMetadata.category);
    if (categoryStats) {
      categoryStats.admitted++;
    }

    // Update rates
    this.metrics.admissionRate = this.metrics.totalAdmitted / this.metrics.totalSubmitted;
    this.metrics.rejectionRate = this.metrics.totalRejected / this.metrics.totalSubmitted;
  }

  /**
   * Updates rejection metrics
   */
  private updateRejectionMetrics(jobMetadata: JobMetadata, reason: string): void {
    this.metrics.totalRejected++;

    // Update priority stats
    const priorityStats = this.metrics.priorityStats.get(jobMetadata.priority);
    if (priorityStats) {
      priorityStats.rejected++;
    }

    // Update category stats
    const categoryStats = this.metrics.categoryStats.get(jobMetadata.category);
    if (categoryStats) {
      categoryStats.rejected++;
    }

    // Update rejection reasons
    const currentCount = this.metrics.rejectionReasons.get(reason) || 0;
    this.metrics.rejectionReasons.set(reason, currentCount + 1);

    // Update rates
    this.metrics.admissionRate = this.metrics.totalAdmitted / this.metrics.totalSubmitted;
    this.metrics.rejectionRate = this.metrics.totalRejected / this.metrics.totalSubmitted;
  }

  /**
   * Records admission decision
   */
  private recordAdmissionDecision(
    jobMetadata: JobMetadata,
    result: AdmissionResult,
    queueState: QueueSnapshot
  ): void {
    this.admissionHistory.push({
      timestamp: Date.now(),
      job: jobMetadata,
      result,
      queueState,
    });

    // Keep only recent history (last 10000 decisions)
    if (this.admissionHistory.length > 10000) {
      this.admissionHistory = this.admissionHistory.slice(-10000);
    }

    // Emit admission decision event
    this.emit('admissionDecision', {
      job: jobMetadata,
      result,
      queueState,
      timestamp: Date.now(),
    });
  }

  /**
   * Starts periodic cleanup of old data
   */
  private startPeriodicCleanup(): void {
    setInterval(() => {
      this.performCleanup();
    }, 300000); // Every 5 minutes
  }

  /**
   * Performs cleanup of old data
   */
  private performCleanup(): void {
    try {
      const now = Date.now();
      const cutoff = now - 3600000; // Keep last hour of history

      // Clean old admission history
      const originalLength = this.admissionHistory.length;
      this.admissionHistory = this.admissionHistory.filter(entry => entry.timestamp > cutoff);

      const cleanedCount = originalLength - this.admissionHistory.length;
      if (cleanedCount > 0) {
        this.logger.debug(`Cleaned ${cleanedCount} old admission records`);
      }

      this.lastCleanupTime = now;

    } catch (error) {
      this.logger.error('Error during admission control cleanup', error instanceof Error ? error : new Error(String(error)));
    }
  }

  // =============================================================================
  // Public API Methods
  // =============================================================================

  /**
   * Gets current admission metrics
   */
  getMetrics(): AdmissionMetrics {
    return { ...this.metrics };
  }

  /**
   * Gets current admission policy
   */
  getPolicy(): AdmissionPolicy {
    return { ...this.policy };
  }

  /**
   * Updates admission policy
   */
  updatePolicy(newPolicy: Partial<AdmissionPolicy>): void {
    this.policy = { ...this.policy, ...newPolicy };
    this.logger.info('Admission policy updated', { context: { policy: this.policy } });
    this.emit('policyUpdated', { policy: this.policy });
  }

  /**
   * Gets queue snapshot
   */
  getQueueSnapshot(queueName: string): QueueSnapshot | undefined {
    return this.queueSnapshots.get(queueName);
  }

  /**
   * Gets all queue snapshots
   */
  getAllQueueSnapshots(): Map<string, QueueSnapshot> {
    return new Map(this.queueSnapshots);
  }

  /**
   * Gets admission history
   */
  getAdmissionHistory(limit?: number): Array<{
    timestamp: number;
    job: JobMetadata;
    result: AdmissionResult;
    queueState: QueueSnapshot;
  }> {
    const history = [...this.admissionHistory].reverse(); // Most recent first
    return limit ? history.slice(0, limit) : history;
  }

  /**
   * Estimates wait time for a job based on current queue state
   */
  estimateWaitTime(jobMetadata: JobMetadata, queueSnapshot: QueueSnapshot): number {
    // Simple estimation based on queue position and average processing time
    const estimatedPosition = queueSnapshot.depth * (jobMetadata.priority / 4); // Rough priority-based position
    return estimatedPosition * queueSnapshot.averageProcessingTime;
  }

  /**
   * Shuts down the admission controller
   */
  async shutdown(): Promise<void> {
    if (this.isShuttingDown) {
      return;
    }

    this.isShuttingDown = true;
    this.logger.info('Shutting down Job Admission Controller');

    // Perform final cleanup
    this.performCleanup();

    this.emit('shutdown');
    this.removeAllListeners();
  }

  /**
   * Gets health status
   */
  getHealthStatus(): {
    healthy: boolean;
    admissionRate: number;
    rejectionRate: number;
    averageDelay: number;
    systemLoad: AdmissionMetrics['systemLoad'];
  } {
    return {
      healthy: this.metrics.admissionRate > 0.8 && this.metrics.rejectionRate < 0.2,
      admissionRate: this.metrics.admissionRate,
      rejectionRate: this.metrics.rejectionRate,
      averageDelay: this.metrics.averageDelay,
      systemLoad: this.metrics.systemLoad,
    };
  }
}

// =============================================================================
// Singleton Instance
// =============================================================================

export const jobAdmissionController = new JobAdmissionController();

// =============================================================================
// Exports
// =============================================================================

export default {
  JobAdmissionController,
  jobAdmissionController,
  JobPriority,
  JobCategory,
};
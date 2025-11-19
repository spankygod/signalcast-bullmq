/**
 * Alert Management System
 * Handles multi-channel alerts with severity levels, escalation, and tracking
 * Provides comprehensive alerting for production monitoring
 */

import { EventEmitter } from 'events';
import { logger, createComponentLogger } from '../utils/logger';
import { SystemMonitor, Alert, Alert as SystemMonitorAlert } from './system-monitor';
import axios from 'axios';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface AlertChannel {
  id: string;
  name: string;
  type: 'console' | 'webhook' | 'email' | 'slack' | 'pagerduty' | 'custom';
  config: AlertChannelConfig;
  enabled: boolean;
  rateLimit: {
    maxPerHour: number;
    remaining: number;
    resetTime: number;
  };
}

export interface AlertChannelConfig {
  url?: string;
  method?: 'POST' | 'GET' | 'PUT';
  headers?: Record<string, string>;
  template?: string;
  recipients?: string[];
  webhookSecret?: string;
  slackWebhookUrl?: string;
  emailSmtp?: {
    host: string;
    port: number;
    secure: boolean;
    auth: {
      user: string;
      pass: string;
    };
  };
  customHandler?: (alert: Alert) => Promise<void>;
}

export interface AlertRule {
  id: string;
  name: string;
  condition: AlertCondition;
  severity: Alert['severity'];
  channels: string[];
  enabled: boolean;
  cooldownPeriod: number; // milliseconds
  escalationRules?: EscalationRule[];
  metadata?: Record<string, any>;
}

export interface AlertCondition {
  component?: string;
  metric?: string;
  operator: 'gt' | 'lt' | 'eq' | 'ne' | 'gte' | 'lte';
  value: number | string;
  duration?: number; // milliseconds
}

export interface EscalationRule {
  level: number;
  delay: number; // milliseconds
  channels: string[];
  message?: string;
}

export interface AlertContext {
  alertId: string;
  ruleId?: string;
  triggerCount: number;
  firstTriggered: number;
  lastTriggered: number;
  acknowledgedBy?: string;
  acknowledgedAt?: number;
  resolvedBy?: string;
  resolvedAt?: number;
  notes?: string[];
}

export interface AlertSummary {
  totalAlerts: number;
  activeAlerts: number;
  resolvedAlerts: number;
  alertsBySeverity: {
    critical: number;
    high: number;
    medium: number;
    low: number;
    info: number;
  };
  alertsByComponent: Record<string, number>;
  recentAlerts: Alert[];
  alertsLast24h: number;
  alertsLast7d: number;
}

export interface AlertManagerConfig {
  enableAlerts: boolean;
  channels: AlertChannel[];
  rules: AlertRule[];
  defaultChannels: string[];
  escalationEnabled: boolean;
  alertRetentionPeriod: number;
  alertAcknowledgementTimeout: number;
  alertResolutionTimeout: number;
  rateLimit: {
    maxPerMinute: number;
    maxPerHour: number;
    windowMs: number;
  };
  templates: {
    [severity: string]: string;
  };
}

// =============================================================================
// Constants and Configuration
// =============================================================================

const DEFAULT_ALERT_MANAGER_CONFIG: AlertManagerConfig = {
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
    {
      id: 'slack',
      name: 'Slack Notifications',
      type: 'slack',
      config: { slackWebhookUrl: process.env.SLACK_WEBHOOK_URL },
      enabled: !!process.env.SLACK_WEBHOOK_URL,
      rateLimit: { maxPerHour: 100, remaining: 100, resetTime: Date.now() + 3600000 },
    },
  ],
  rules: [],
  defaultChannels: ['console'],
  escalationEnabled: true,
  alertRetentionPeriod: 604800000, // 7 days
  alertAcknowledgementTimeout: 3600000, // 1 hour
  alertResolutionTimeout: 86400000, // 24 hours
  rateLimit: {
    maxPerMinute: 10,
    maxPerHour: 100,
    windowMs: 60000,
  },
  templates: {
    critical: '🚨 CRITICAL ALERT: {component} - {message}',
    high: '⚠️ HIGH ALERT: {component} - {message}',
    medium: '⚡ MEDIUM ALERT: {component} - {message}',
    low: 'ℹ️ LOW ALERT: {component} - {message}',
    info: 'ℹ️ INFO ALERT: {component} - {message}',
  },
};

// =============================================================================
// Alert Manager Class
// =============================================================================

export class AlertManager extends EventEmitter {
  private systemMonitor: SystemMonitor;
  private config: AlertManagerConfig;
  private channels: Map<string, AlertChannel> = new Map();
  private rules: Map<string, AlertRule> = new Map();
  private alertContexts: Map<string, AlertContext> = new Map();
  private activeAlerts: Map<string, Alert> = new Map();
  private resolvedAlerts: Map<string, Alert> = new Map();
  private rateLimitTracker: Map<string, { count: number; resetTime: number }> = new Map();
  private alertHistory: Alert[] = [];
  private logger = createComponentLogger('alert-manager');
  private alertCleanupInterval?: NodeJS.Timeout;
  private escalationTimers: Map<string, NodeJS.Timeout> = new Map();

  constructor(
    systemMonitor: SystemMonitor,
    config: Partial<AlertManagerConfig> = {}
  ) {
    super();
    this.systemMonitor = systemMonitor;
    this.config = { ...DEFAULT_ALERT_MANAGER_CONFIG, ...config };

    this.initialize();
  }

  // =============================================================================
  // Initialization Methods
  // =============================================================================

  /**
   * Initialize the alert manager
   */
  private initialize(): void {
    // Setup system monitor event listeners
    this.systemMonitor.on('metrics-collected', (metrics) => {
      this.processMetricsForAlerts(metrics);
    });

    this.systemMonitor.on('health-score-updated', (healthData) => {
      this.processHealthScoreAlerts(healthData);
    });

    this.systemMonitor.on('alert-created', (alert) => {
      this.handleSystemMonitorAlert(alert);
    });

    // Initialize channels and rules
    this.initializeChannels();
    this.initializeRules();

    // Start alert cleanup
    this.startAlertCleanup();

    this.logger.info('Alert Manager initialized', {
      channels: this.channels.size,
      rules: this.rules.size,
      escalation: this.config.escalationEnabled,
    });
  }

  /**
   * Initialize alert channels
   */
  private initializeChannels(): void {
    for (const channel of this.config.channels) {
      this.channels.set(channel.id, channel);
    }
  }

  /**
   * Initialize alert rules
   */
  private initializeRules(): void {
    // Add default rules if none configured
    if (this.config.rules.length === 0) {
      this.addDefaultRules();
    }

    for (const rule of this.config.rules) {
      this.rules.set(rule.id, rule);
    }
  }

  /**
   * Add default alert rules
   */
  private addDefaultRules(): void {
    const defaultRules: AlertRule[] = [
      {
        id: 'redis-connection-lost',
        name: 'Redis Connection Lost',
        condition: {
          component: 'redis',
          metric: 'connected',
          operator: 'eq',
          value: 0, // false -> 0 to match string | number type
        },
        severity: 'critical',
        channels: this.config.defaultChannels,
        enabled: true,
        cooldownPeriod: 300000, // 5 minutes
        metadata: { autoResolve: false },
      },
      {
        id: 'redis-latency-high',
        name: 'Redis Latency High',
        condition: {
          component: 'redis',
          metric: 'avgLatency',
          operator: 'gt',
          value: 100, // 100ms
        },
        severity: 'high',
        channels: this.config.defaultChannels,
        enabled: true,
        cooldownPeriod: 300000,
      },
      {
        id: 'database-connection-lost',
        name: 'Database Connection Lost',
        condition: {
          component: 'database',
          metric: 'connected',
          operator: 'eq',
          value: 0, // false -> 0 to match string | number type
        },
        severity: 'critical',
        channels: this.config.defaultChannels,
        enabled: true,
        cooldownPeriod: 300000,
        metadata: { autoResolve: false },
      },
      {
        id: 'database-latency-high',
        name: 'Database Latency High',
        condition: {
          component: 'database',
          metric: 'avgQueryTime',
          operator: 'gt',
          value: 1000, // 1000ms
        },
        severity: 'high',
        channels: this.config.defaultChannels,
        enabled: true,
        cooldownPeriod: 300000,
      },
      {
        id: 'queue-depth-high',
        name: 'Queue Depth High',
        condition: {
          component: 'queue',
          metric: 'depth',
          operator: 'gt',
          value: 1000,
        },
        severity: 'medium',
        channels: this.config.defaultChannels,
        enabled: true,
        cooldownPeriod: 300000,
      },
      {
        id: 'queue-error-rate-high',
        name: 'Queue Error Rate High',
        condition: {
          component: 'queue',
          metric: 'errorRate',
          operator: 'gt',
          value: 0.05, // 5%
        },
        severity: 'medium',
        channels: this.config.defaultChannels,
        enabled: true,
        cooldownPeriod: 300000,
      },
      {
        id: 'cpu-usage-high',
        name: 'CPU Usage High',
        condition: {
          component: 'system',
          metric: 'cpuUsage',
          operator: 'gt',
          value: 90, // 90%
        },
        severity: 'high',
        channels: this.config.defaultChannels,
        enabled: true,
        cooldownPeriod: 300000,
      },
      {
        id: 'memory-usage-high',
        name: 'Memory Usage High',
        condition: {
          component: 'system',
          metric: 'memoryUsage',
          operator: 'gt',
          value: 85, // 85%
        },
        severity: 'high',
        channels: this.config.defaultChannels,
        enabled: true,
        cooldownPeriod: 300000,
      },
      {
        id: 'disk-usage-high',
        name: 'Disk Usage High',
        condition: {
          component: 'system',
          metric: 'diskUsage',
          operator: 'gt',
          value: 90, // 90%
        },
        severity: 'medium',
        channels: this.config.defaultChannels,
        enabled: true,
        cooldownPeriod: 300000,
      },
      {
        id: 'health-score-low',
        name: 'Health Score Low',
        condition: {
          component: 'system',
          metric: 'healthScore',
          operator: 'lt',
          value: 60,
        },
        severity: 'medium',
        channels: this.config.defaultChannels,
        enabled: true,
        cooldownPeriod: 300000,
      },
    ];

    for (const rule of defaultRules) {
      this.rules.set(rule.id, rule);
    }
  }

  // =============================================================================
  // Alert Processing Methods
  // =============================================================================

  /**
   * Process metrics for potential alerts
   */
  private async processMetricsForAlerts(metrics: any): Promise<void> {
    if (!this.config.enableAlerts) return;

    for (const rule of this.rules.values()) {
      if (!rule.enabled) continue;

      if (await this.evaluateRule(rule, metrics)) {
        await this.createAlert(rule, metrics);
      }
    }
  }

  /**
   * Process health score alerts
   */
  private async processHealthScoreAlerts(healthData: any): Promise<void> {
    if (!this.config.enableAlerts) return;

    const healthRule = this.rules.get('health-score-low');
    if (healthRule && healthRule.enabled) {
      const score = healthData.score;
      if (this.evaluateCondition(healthRule.condition, { healthScore: score })) {
        await this.createAlert(healthRule, { healthScore: score });
      }
    }
  }

  /**
   * Handle alerts from system monitor
   */
  private async handleSystemMonitorAlert(alert: SystemMonitorAlert): Promise<void> {
    if (!this.config.enableAlerts) return;

    this.logger.info('Handling system monitor alert', {
      alertId: alert.id,
      severity: alert.severity,
      component: alert.component,
    });

    // Convert system monitor alert to our format
    const formattedAlert: Alert = {
      id: alert.id,
      severity: alert.severity,
      component: alert.component,
      message: alert.message,
      timestamp: alert.timestamp,
      resolved: alert.resolved,
      acknowledgedBy: alert.acknowledgedBy,
      metadata: alert.metadata,
    };

    this.activeAlerts.set(alert.id, formattedAlert);

    // Send to channels
    await this.sendAlert(formattedAlert);

    this.emit('alert-handled', formattedAlert);
  }

  /**
   * Evaluate a rule against metrics
   */
  private async evaluateRule(rule: AlertRule, metrics: any): Promise<boolean> {
    const condition = rule.condition;
    const metricValue = this.getMetricValue(metrics, condition.component, condition.metric);

    if (metricValue === undefined) {
      return false;
    }

    // Check cooldown period
    const context = this.alertContexts.get(rule.id);
    if (context && Date.now() - context.lastTriggered < rule.cooldownPeriod) {
      return false;
    }

    return this.evaluateCondition(condition, { [condition.metric || 'value']: metricValue });
  }

  /**
   * Evaluate a condition
   */
  private evaluateCondition(condition: AlertCondition, data: Record<string, any>): boolean {
    const value = data[condition.metric || 'value'];
    if (value === undefined) return false;

    switch (condition.operator) {
      case 'gt':
        return value > condition.value;
      case 'lt':
        return value < condition.value;
      case 'eq':
        return value === condition.value;
      case 'ne':
        return value !== condition.value;
      case 'gte':
        return value >= condition.value;
      case 'lte':
        return value <= condition.value;
      default:
        return false;
    }
  }

  /**
   * Get metric value from metrics data
   */
  private getMetricValue(metrics: any, component?: string, metric?: string): any {
    if (!component || !metric) return undefined;

    const componentData = metrics.components?.[component];
    if (!componentData) return undefined;

    // Navigate through nested properties
    const parts = metric.split('.');
    let value = componentData;
    for (const part of parts) {
      value = value?.[part];
    }

    return value;
  }

  /**
   * Create an alert
   */
  private async createAlert(rule: AlertRule, contextData: any): Promise<void> {
    const alertId = `alert-${rule.id}-${Date.now()}`;
    const message = this.generateAlertMessage(rule, contextData);

    const alert: Alert = {
      id: alertId,
      severity: rule.severity,
      component: rule.condition.component || 'system',
      message,
      timestamp: Date.now(),
      resolved: false,
      metadata: {
        ruleId: rule.id,
        ruleName: rule.name,
        contextData,
        ...rule.metadata,
      },
    };

    // Initialize alert context
    this.alertContexts.set(alertId, {
      alertId,
      ruleId: rule.id,
      triggerCount: 1,
      firstTriggered: Date.now(),
      lastTriggered: Date.now(),
    });

    this.activeAlerts.set(alertId, alert);
    this.alertHistory.push(alert);

    // Send alert to channels
    await this.sendAlert(alert);

    // Handle escalation
    if (this.config.escalationEnabled && rule.escalationRules) {
      this.startEscalation(alert, rule);
    }

    this.logger.info('Alert created', {
      alertId,
      ruleId: rule.id,
      severity: rule.severity,
      message,
    });

    this.emit('alert-created', alert);
  }

  /**
   * Generate alert message from rule
   */
  private generateAlertMessage(rule: AlertRule, contextData: any): string {
    const template = this.config.templates[rule.severity] || '{message}';
    const component = rule.condition.component || 'system';
    const metric = rule.condition.metric || 'value';
    const value = contextData[metric] || rule.condition.value;

    return template
      .replace('{component}', component)
      .replace('{metric}', metric)
      .replace('{value}', String(value))
      .replace('{message}', `${component} ${metric} is ${rule.condition.operator} ${rule.condition.value}`);
  }

  /**
   * Send alert to configured channels
   */
  private async sendAlert(alert: Alert): Promise<void> {
    const rule = alert.metadata?.ruleId ? this.rules.get(alert.metadata.ruleId) : null;
    const channelIds = rule?.channels || this.config.defaultChannels;

    for (const channelId of channelIds) {
      const channel = this.channels.get(channelId);
      if (!channel || !channel.enabled) continue;

      // Check rate limits
      if (!this.checkRateLimit(channelId, channel)) {
        this.logger.warn('Rate limit exceeded for channel', { channelId, alertId: alert.id });
        continue;
      }

      try {
        await this.sendToChannel(alert, channel);
        this.logger.debug('Alert sent to channel', { channelId, alertId: alert.id });
      } catch (error) {
        this.logger.error('Failed to send alert to channel', {
          channelId,
          alertId: alert.id,
          error: error instanceof Error ? error : new Error(String(error)),
        });
      }
    }
  }

  /**
   * Send alert to specific channel
   */
  private async sendToChannel(alert: Alert, channel: AlertChannel): Promise<void> {
    switch (channel.type) {
      case 'console':
        await this.sendToConsole(alert, channel);
        break;
      case 'webhook':
        await this.sendToWebhook(alert, channel);
        break;
      case 'email':
        await this.sendToEmail(alert, channel);
        break;
      case 'slack':
        await this.sendToSlack(alert, channel);
        break;
      case 'custom':
        await this.sendToCustom(alert, channel);
        break;
      default:
        this.logger.warn('Unsupported alert channel type', { type: channel.type });
    }
  }

  /**
   * Send alert to console
   */
  private async sendToConsole(alert: Alert, channel: AlertChannel): Promise<void> {
    const timestamp = new Date(alert.timestamp).toISOString();
    const message = `[${timestamp}] [${alert.severity.toUpperCase()}] [${alert.component}] ${alert.message}`;

    if (alert.severity === 'critical' || alert.severity === 'high') {
      console.error(message);
    } else {
      console.log(message);
    }
  }

  /**
   * Send alert to webhook
   */
  private async sendToWebhook(alert: Alert, channel: AlertChannel): Promise<void> {
    if (!channel.config.url) return;

    const payload = {
      alert,
      timestamp: new Date().toISOString(),
      source: 'signalcast-bullmq',
    };

    const config = {
      method: channel.config.method || 'POST',
      url: channel.config.url,
      headers: {
        'Content-Type': 'application/json',
        ...channel.config.headers,
      },
      data: payload,
      timeout: 10000,
    };

    const response = await axios(config);
    return response.data;
  }

  /**
   * Send alert to Slack
   */
  private async sendToSlack(alert: Alert, channel: AlertChannel): Promise<void> {
    if (!channel.config.slackWebhookUrl) return;

    const colorMap: Record<string, string> = {
      critical: 'danger',
      high: 'warning',
      medium: 'warning',
      low: 'good',
      info: '#17a2b8',
    };

    const payload = {
      text: `Alert: ${alert.severity.toUpperCase()} - ${alert.component}`,
      attachments: [
        {
          color: colorMap[alert.severity] || '#17a2b8',
          title: alert.message,
          fields: [
            {
              title: 'Component',
              value: alert.component,
              short: true,
            },
            {
              title: 'Severity',
              value: alert.severity.toUpperCase(),
              short: true,
            },
            {
              title: 'Time',
              value: new Date(alert.timestamp).toISOString(),
              short: true,
            },
          ],
          footer: 'SignalCast BullMQ',
          ts: Math.floor(alert.timestamp / 1000),
        },
      ],
    };

    const response = await axios.post(channel.config.slackWebhookUrl, payload);
    return response.data;
  }

  /**
   * Send alert to email (placeholder implementation)
   */
  private async sendToEmail(alert: Alert, channel: AlertChannel): Promise<void> {
    // This would integrate with an email service like SendGrid, SES, etc.
    this.logger.info('Email alert would be sent', {
      alertId: alert.id,
      recipients: channel.config.recipients,
    });
  }

  /**
   * Send alert to custom handler
   */
  private async sendToCustom(alert: Alert, channel: AlertChannel): Promise<void> {
    if (!channel.config.customHandler) return;

    try {
      await channel.config.customHandler(alert);
    } catch (error) {
      this.logger.error('Custom alert handler failed', {
        channelId: channel.id,
        error: error instanceof Error ? error : new Error(String(error)),
      });
    }
  }

  // =============================================================================
  // Alert Management Methods
  // =============================================================================

  /**
   * Acknowledge an alert
   */
  public async acknowledgeAlert(
    alertId: string,
    acknowledgedBy: string,
    notes?: string
  ): Promise<boolean> {
    const alert = this.activeAlerts.get(alertId);
    if (!alert) return false;

    alert.acknowledgedBy = acknowledgedBy;
    const context = this.alertContexts.get(alertId);
    if (context) {
      context.acknowledgedBy = acknowledgedBy;
      context.acknowledgedAt = Date.now();
      if (notes) {
        context.notes = context.notes || [];
        context.notes.push(notes);
      }
    }

    this.logger.info('Alert acknowledged', {
      alertId,
      acknowledgedBy,
    });

    this.emit('alert-acknowledged', { alert, acknowledgedBy, notes });
    return true;
  }

  /**
   * Resolve an alert
   */
  public async resolveAlert(
    alertId: string,
    resolvedBy: string,
    notes?: string
  ): Promise<boolean> {
    const alert = this.activeAlerts.get(alertId);
    if (!alert) return false;

    alert.resolved = true;
    alert.timestamp = Date.now(); // Update timestamp to resolution time
    const context = this.alertContexts.get(alertId);
    if (context) {
      context.resolvedBy = resolvedBy;
      context.resolvedAt = Date.now();
      if (notes) {
        context.notes = context.notes || [];
        context.notes.push(notes);
      }
    }

    // Move from active to resolved
    this.activeAlerts.delete(alertId);
    this.resolvedAlerts.set(alertId, alert);

    // Stop escalation timers
    if (this.escalationTimers.has(alertId)) {
      clearTimeout(this.escalationTimers.get(alertId)!);
      this.escalationTimers.delete(alertId);
    }

    this.logger.info('Alert resolved', {
      alertId,
      resolvedBy,
    });

    this.emit('alert-resolved', { alert, resolvedBy, notes });
    return true;
  }

  /**
   * Get alert summary
   */
  public getAlertSummary(): AlertSummary {
    const now = Date.now();
    const last24h = now - 86400000;
    const last7d = now - 604800000;

    const alertsBySeverity = {
      critical: 0,
      high: 0,
      medium: 0,
      low: 0,
      info: 0,
    };

    const alertsByComponent: Record<string, number> = {};

    // Process alert history
    for (const alert of this.alertHistory) {
      // Count by severity
      alertsBySeverity[alert.severity]++;

      // Count by component
      alertsByComponent[alert.component] = (alertsByComponent[alert.component] || 0) + 1;
    }

    // Count recent alerts
    const recentAlerts = this.alertHistory.filter(alert => alert.timestamp > last24h);
    const alertsLast24h = recentAlerts.length;
    const alertsLast7d = this.alertHistory.filter(alert => alert.timestamp > last7d).length;

    // Get active alerts
    const activeAlerts = Array.from(this.activeAlerts.values());
    const resolvedAlerts = Array.from(this.resolvedAlerts.values());

    // Update severity counts for active alerts
    for (const alert of activeAlerts) {
      alertsBySeverity[alert.severity]++;
      alertsByComponent[alert.component] = (alertsByComponent[alert.component] || 0) + 1;
    }

    return {
      totalAlerts: this.alertHistory.length,
      activeAlerts: activeAlerts.length,
      resolvedAlerts: resolvedAlerts.length,
      alertsBySeverity,
      alertsByComponent,
      recentAlerts: activeAlerts.slice(0, 10),
      alertsLast24h,
      alertsLast7d,
    };
  }

  /**
   * Get alert history
   */
  public getAlertHistory(
    limit = 100,
    severity?: string,
    component?: string,
    resolved?: boolean
  ): Alert[] {
    let filtered = this.alertHistory;

    if (severity) {
      filtered = filtered.filter(alert => alert.severity === severity);
    }

    if (component) {
      filtered = filtered.filter(alert => alert.component === component);
    }

    if (resolved !== undefined) {
      filtered = filtered.filter(alert => alert.resolved === resolved);
    }

    return filtered.slice(-limit);
  }

  /**
   * Get active alerts
   */
  public getActiveAlerts(): Alert[] {
    return Array.from(this.activeAlerts.values());
  }

  /**
   * Get resolved alerts
   */
  public getResolvedAlerts(): Alert[] {
    return Array.from(this.resolvedAlerts.values());
  }

  // =============================================================================
  // Escalation Methods
  // =============================================================================

  /**
   * Start escalation for an alert
   */
  private startEscalation(alert: Alert, rule: AlertRule): void {
    if (!rule.escalationRules) return;

    let level = 0;
    const escalationInterval = setInterval(() => {
      level++;

      const escalationRule = rule.escalationRules?.find(r => r.level === level);
      if (!escalationRule) {
        clearInterval(escalationInterval);
        return;
      }

      // Send escalated alert
      this.sendEscalatedAlert(alert, escalationRule);

      if (level >= rule.escalationRules!.length) {
        clearInterval(escalationInterval);
      }
    }, rule.escalationRules[0]?.delay || 300000); // 5 minutes default
  }

  /**
   * Send escalated alert
   */
  private async sendEscalatedAlert(alert: Alert, rule: EscalationRule): Promise<void> {
    const escalatedAlert: Alert = {
      ...alert,
      id: `${alert.id}-escalated-${Date.now()}`,
      message: rule.message || `${alert.message} [ESCALATED]`,
      timestamp: Date.now(),
      metadata: {
        ...alert.metadata,
        escalationLevel: rule.level,
      },
    };

    // Send to escalation channels
    for (const channelId of rule.channels) {
      const channel = this.channels.get(channelId);
      if (channel && channel.enabled) {
        await this.sendToChannel(escalatedAlert, channel);
      }
    }

    this.logger.info('Alert escalated', {
      originalAlertId: alert.id,
      escalatedAlertId: escalatedAlert.id,
      level: rule.level,
    });
  }

  // =============================================================================
  // Utility Methods
  // =============================================================================

  /**
   * Check rate limits for a channel
   */
  private checkRateLimit(channelId: string, channel: AlertChannel): boolean {
    const now = Date.now();
    const tracker = this.rateLimitTracker.get(channelId);

    if (!tracker || now > tracker.resetTime) {
      // Reset rate limit
      this.rateLimitTracker.set(channelId, { count: 1, resetTime: now + this.config.rateLimit.windowMs });
      return true;
    }

    if (tracker.count >= this.config.rateLimit.maxPerMinute) {
      return false;
    }

    tracker.count++;
    return true;
  }

  /**
   * Add a new alert channel
   */
  public addChannel(channel: AlertChannel): void {
    this.channels.set(channel.id, channel);
    this.logger.info('Alert channel added', { channelId: channel.id, type: channel.type });
  }

  /**
   * Remove an alert channel
   */
  public removeChannel(channelId: string): boolean {
    const removed = this.channels.delete(channelId);
    if (removed) {
      this.logger.info('Alert channel removed', { channelId });
    }
    return removed;
  }

  /**
   * Add a new alert rule
   */
  public addRule(rule: AlertRule): void {
    this.rules.set(rule.id, rule);
    this.logger.info('Alert rule added', { ruleId: rule.id, name: rule.name });
  }

  /**
   * Remove an alert rule
   */
  public removeRule(ruleId: string): boolean {
    const removed = this.rules.delete(ruleId);
    if (removed) {
      this.logger.info('Alert rule removed', { ruleId });
    }
    return removed;
  }

  /**
   * Enable or disable a channel
   */
  public setChannelEnabled(channelId: string, enabled: boolean): boolean {
    const channel = this.channels.get(channelId);
    if (channel) {
      channel.enabled = enabled;
      this.logger.info('Alert channel status updated', { channelId, enabled });
      return true;
    }
    return false;
  }

  /**
   * Enable or disable a rule
   */
  public setRuleEnabled(ruleId: string, enabled: boolean): boolean {
    const rule = this.rules.get(ruleId);
    if (rule) {
      rule.enabled = enabled;
      this.logger.info('Alert rule status updated', { ruleId, enabled });
      return true;
    }
    return false;
  }

  // =============================================================================
  // Cleanup Methods
  // =============================================================================

  /**
   * Start alert cleanup
   */
  private startAlertCleanup(): void {
    this.alertCleanupInterval = setInterval(() => {
      this.cleanupOldAlertContexts(); // Fixed method name
      this.cleanupRateLimitTracker();
    }, 3600000); // Run every hour
  }

  /**
   * Cleanup old alert contexts
   */
  private cleanupOldAlertContexts(): void {
    const cutoffTime = Date.now() - this.config.alertRetentionPeriod;

    for (const [alertId, context] of this.alertContexts.entries()) {
      if (context.lastTriggered < cutoffTime) {
        this.alertContexts.delete(alertId);
        this.resolvedAlerts.delete(alertId);
      }
    }

    // Clean up alert history
    this.alertHistory = this.alertHistory.filter(alert =>
      alert.timestamp > cutoffTime
    );

    this.logger.debug('Alert contexts cleaned up', {
      remainingContexts: this.alertContexts.size,
      remainingHistory: this.alertHistory.length,
    });
  }

  /**
   * Cleanup rate limit tracker
   */
  private cleanupRateLimitTracker(): void {
    const now = Date.now();

    for (const [channelId, tracker] of this.rateLimitTracker.entries()) {
      if (now > tracker.resetTime) {
        this.rateLimitTracker.delete(channelId);
      }
    }
  }

  /**
   * Cleanup resources
   */
  public cleanup(): void {
    if (this.alertCleanupInterval) {
      clearInterval(this.alertCleanupInterval);
    }

    // Clear all escalation timers
    for (const timer of this.escalationTimers.values()) {
      clearTimeout(timer);
    }
    this.escalationTimers.clear();

    // Clear data structures
    this.alertContexts.clear();
    this.activeAlerts.clear();
    this.resolvedAlerts.clear();
    this.rateLimitTracker.clear();
    this.alertHistory = [];

    this.logger.info('Alert Manager cleaned up');
  }
}

// =============================================================================
// Export
// =============================================================================

export { AlertManager as default };
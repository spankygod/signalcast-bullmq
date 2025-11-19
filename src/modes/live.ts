/**
 * Live mode for real-time WebSocket updates from Polymarket
 * Maintains WebSocket connection and handles real-time event/market updates
 * Provides comprehensive error handling, reconnection logic, and state management
 */

import { EventEmitter } from 'events';
import { getPolymarketWebSocketClient, PolymarketWebSocketClient } from '../services/polymarket.ws';
import { EventsQueue, createEventsQueue } from '../queues/events.queue';
import { MarketsQueue, createMarketsQueue } from '../queues/markets.queue';
import { Redis } from 'ioredis';
import { getRedisConnection } from '../redis/connection';
import { PooledRedisClient } from '../config/redis';
import { createRedisHelper, RedisHelper } from '../utils/redis-helper';
import { logger, createComponentLogger } from '../utils/logger';
import { sleep } from '../utils/sleep';
import { retry } from '../utils/retry';
import {
  PolymarketEvent,
  PolymarketMarket,
  ProcessEventData,
  ProcessMarketData,
  UUIDString,
  IngestionError,
  MarketUpdateMessage,
  EventUpdateMessage,
  PriceUpdateMessage,
  ResolutionUpdateMessage,
  TradeUpdateMessage,
  OrderBookUpdateMessage,
} from '../types';
import { getAtomicStateManager } from '../services/atomic-state-manager';
import { getTimerManager, clearComponentTimers } from '../utils/timer-manager';
import { getErrorBoundary, safeSetTimeout, safeSetInterval, safeEventListener, ErrorCategory, ErrorSeverity } from '../utils/error-boundaries';
import { getGlobalErrorHandler } from '../utils/global-error-handler';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface LiveConfig {
  reconnectAttempts: number;
  reconnectDelayMs: number;
  maxReconnectDelayMs: number;
  heartbeatIntervalMs: number;
  subscriptionRetries: number;
  subscriptionRetryDelayMs: number;
  enableAutoSubscription: boolean;
  subscribeToAllMarkets: boolean;
  subscribeToAllEvents: boolean;
  subscribeToPriceUpdates: boolean;
  subscribeToTrades: boolean;
  subscribeToOrderBook: boolean;
  enableSubscriptionPersistence: boolean;
  messageProcessingTimeoutMs: number;
  queuePriority: number;
  batchSize: number;
  batchFlushIntervalMs: number;
  enableBatching: boolean;
}

export interface LiveProgress {
  status: 'connecting' | 'connected' | 'disconnected' | 'subscribing' | 'subscribed' | 'error';
  connectedAt?: Date;
  lastMessageAt?: Date;
  messagesReceived: number;
  messagesProcessed: number;
  subscriptionStatus: Record<string, boolean>;
  reconnectAttempts: number;
  lastError?: string;
  uptime?: number;
}

export interface LiveStats {
  connectedTime: number;
  messagesReceived: number;
  messagesProcessed: number;
  eventsEnqueued: number;
  marketsEnqueued: number;
  priceUpdates: number;
  tradeUpdates: number;
  resolutionUpdates: number;
  errors: number;
  reconnectCount: number;
  averageMessageProcessingTime: number;
}

export interface LiveState {
  isRunning: boolean;
  isConnected: boolean;
  startedAt?: Date;
  connectedAt?: Date;
  lastMessageAt?: Date;
  sessionId?: string;
  subscriptions: Set<string>;
}

export interface QueuedMessage {
  id: string;
  type: string;
  data: any;
  timestamp: number;
  attempts: number;
}

// =============================================================================
// Redis Keys for State Management
// =============================================================================

const REDIS_KEYS = {
  LIVE_STATE: 'ingestion:live:state',
  LIVE_PROGRESS: 'ingestion:live:progress',
  LIVE_STATS: 'ingestion:live:stats',
  SUBSCRIPTIONS: 'ingestion:live:subscriptions',
  SESSION_ID: 'ingestion:live:session_id',
  MESSAGE_BUFFER: 'ingestion:live:message_buffer',
} as const;

// =============================================================================
// Live Mode Implementation
// =============================================================================

export class LiveMode extends EventEmitter {
  private config: LiveConfig;
  private wsClient: PolymarketWebSocketClient;
  private eventsQueue: EventsQueue;
  private marketsQueue: MarketsQueue;
  private redis: PooledRedisClient;
  private redisHelper: RedisHelper;
  private logger = createComponentLogger('live-mode');
  private atomicStateManager = getAtomicStateManager();
  private timerManager = getTimerManager();
  private errorBoundary = getErrorBoundary();
  private globalErrorHandler = getGlobalErrorHandler();
  private isRunning = false;
  private shouldStop = false;
  private sessionId: string | null = null;

  // Message batching
  private messageBuffer: QueuedMessage[] = [];
  private batchFlushTimer: NodeJS.Timeout | null = null;

  // State tracking
  private reconnectAttempts = 0;
  private messagesReceived = 0;
  private messagesProcessed = 0;
  private eventsEnqueued = 0;
  private marketsEnqueued = 0;
  private errors = 0;

  // Timers - managed by TimerManager
  private statsUpdateTimer: NodeJS.Timeout | null = null;
  private statsKey = 'live:stats';
  private countersKey = 'live:counters';
  private componentId = 'live-mode';

  constructor(config?: Partial<LiveConfig>, eventsQueue?: EventsQueue, marketsQueue?: MarketsQueue) {
    super();

    this.config = {
      reconnectAttempts: 10,
      reconnectDelayMs: 1000,
      maxReconnectDelayMs: 30000,
      heartbeatIntervalMs: 30000,
      subscriptionRetries: 3,
      subscriptionRetryDelayMs: 5000,
      enableAutoSubscription: true,
      subscribeToAllMarkets: true,
      subscribeToAllEvents: true,
      subscribeToPriceUpdates: true,
      subscribeToTrades: true,
      subscribeToOrderBook: false,
      enableSubscriptionPersistence: true,
      messageProcessingTimeoutMs: 10000,
      queuePriority: 5,
      batchSize: 50,
      batchFlushIntervalMs: 1000,
      enableBatching: true,
      ...config,
    };

    this.wsClient = getPolymarketWebSocketClient({
      reconnect: true,
      maxReconnectAttempts: this.config.reconnectAttempts,
      reconnectDelay: this.config.reconnectDelayMs,
      maxReconnectDelay: this.config.maxReconnectDelayMs,
      heartbeatInterval: this.config.heartbeatIntervalMs,
    });

    // Use injected queues from IngestionController instead of creating new ones
    this.eventsQueue = eventsQueue || createEventsQueue();
    this.marketsQueue = marketsQueue || createMarketsQueue();
    this.redis = getRedisConnection();
    this.redisHelper = createRedisHelper(this.redis);

    this.setupWebSocketHandlers();

    this.logger.info('Live mode initialized', {
      context: {
        config: this.config,
      },
    });
  }

  /**
   * Starts the live mode
   */
  async start(): Promise<void> {
    if (this.isRunning) {
      throw new IngestionError('Live mode is already running', 'LIVE_ALREADY_RUNNING');
    }

    this.isRunning = true;
    this.shouldStop = false;
    this.sessionId = `live_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;

    this.logger.info('Starting live mode', {
      context: {
        sessionId: this.sessionId,
        config: this.config,
      },
    });

    this.emit('started', { sessionId: this.sessionId });

    try {
      await this.updateState({
        isRunning: true,
        isConnected: false,
        startedAt: new Date(),
        sessionId: this.sessionId,
        subscriptions: new Set(),
      });

      await this.setSessionId(this.sessionId);

      // Connect to WebSocket
      await this.connect();

      // Start stats update timer
      this.startStatsUpdateTimer();

      this.logger.info('Live mode started successfully', {
        context: {
          sessionId: this.sessionId,
        },
      });

    } catch (error) {
      this.logger.error('Failed to start live mode', error instanceof Error ? error : new Error(String(error)), {
        context: {
          sessionId: this.sessionId,
        },
      });

      this.emit('failed', {
        sessionId: this.sessionId,
        error: error instanceof Error ? error.message : String(error),
      });

      try {
        await this.stop();
      } catch (stopError) {
        this.logger.error('Error during emergency stop in live mode', stopError instanceof Error ? stopError : new Error(String(stopError)));
        // Force cleanup of timers even if stop fails
        this.clearTimers();
      }
      throw error;
    }
  }

  /**
   * Stops the live mode
   */
  async stop(): Promise<void> {
    if (!this.isRunning) {
      return;
    }

    this.logger.info('Stopping live mode', {
      context: {
        sessionId: this.sessionId,
      },
    });

    this.shouldStop = true;

    // Clear timers
    this.clearTimers();

    // Flush any remaining buffered messages
    if (this.config.enableBatching) {
      await this.flushMessageBuffer();
    }

    // Disconnect WebSocket
    try {
      await this.wsClient.disconnect();
    } catch (error) {
      this.logger.error('Error during WebSocket disconnect', error instanceof Error ? error : new Error(String(error)));
    }

    // Update state
    await this.updateState({
      isRunning: false,
      isConnected: false,
    });

    this.isRunning = false;

    this.logger.info('Live mode stopped');
    this.emit('stopped', { sessionId: this.sessionId });
  }

  /**
   * Connects to the WebSocket
   */
  private async connect(): Promise<void> {
    this.updateProgress({
      status: 'connecting',
      messagesReceived: this.messagesReceived,
      messagesProcessed: this.messagesProcessed,
      subscriptionStatus: {},
      reconnectAttempts: this.reconnectAttempts,
    });

    try {
      await this.wsClient.connect();

      this.reconnectAttempts = 0;
      this.updateProgress({
        status: 'connected',
        connectedAt: new Date(),
        messagesReceived: this.messagesReceived,
        messagesProcessed: this.messagesProcessed,
        subscriptionStatus: {},
        reconnectAttempts: this.reconnectAttempts,
      });

      this.logger.info('WebSocket connected successfully');

      // Auto-subscribe to channels if enabled
      if (this.config.enableAutoSubscription) {
        await this.setupSubscriptions();
      }

    } catch (error) {
      this.reconnectAttempts++;
      this.errors++;

      this.updateProgress({
        status: 'error',
        messagesReceived: this.messagesReceived,
        messagesProcessed: this.messagesProcessed,
        subscriptionStatus: {},
        reconnectAttempts: this.reconnectAttempts,
        lastError: error instanceof Error ? error.message : String(error),
      });

      this.logger.error('Failed to connect to WebSocket', error instanceof Error ? error : new Error(String(error)));

      throw error;
    }
  }

  /**
   * Sets up subscriptions to various channels
   */
  private async setupSubscriptions(): Promise<void> {
    this.updateProgress({
      status: 'subscribing',
      messagesReceived: this.messagesReceived,
      messagesProcessed: this.messagesProcessed,
      subscriptionStatus: {},
      reconnectAttempts: this.reconnectAttempts,
    });

    const subscriptions: string[] = [];

    try {
      // Subscribe to all markets if enabled
      if (this.config.subscribeToAllMarkets) {
        await retry(
          async () => {
            await this.wsClient.subscribeToAllMarkets();
            subscriptions.push('markets:all');
          },
          {
            maxAttempts: this.config.subscriptionRetries,
            baseDelay: this.config.subscriptionRetryDelayMs,
            name: 'subscribe-markets',
          }
        );
      }

      // Subscribe to all events if enabled
      if (this.config.subscribeToAllEvents) {
        await retry(
          async () => {
            await this.wsClient.subscribeToAllEvents();
            subscriptions.push('events:all');
          },
          {
            maxAttempts: this.config.subscriptionRetries,
            baseDelay: this.config.subscriptionRetryDelayMs,
            name: 'subscribe-events',
          }
        );
      }

      // Update state with subscriptions
      await this.updateState({
        subscriptions: new Set(subscriptions),
      });

      this.updateProgress({
        status: 'subscribed',
        messagesReceived: this.messagesReceived,
        messagesProcessed: this.messagesProcessed,
        subscriptionStatus: subscriptions.reduce((acc, sub) => {
          acc[sub] = true;
          return acc;
        }, {} as Record<string, boolean>),
        reconnectAttempts: this.reconnectAttempts,
      });

      this.logger.info('Subscriptions setup completed', {
        context: {
          subscriptions,
        },
      });

    } catch (error) {
      this.errors++;

      this.updateProgress({
        status: 'error',
        messagesReceived: this.messagesReceived,
        messagesProcessed: this.messagesProcessed,
        subscriptionStatus: subscriptions.reduce((acc, sub) => {
          acc[sub] = false;
          return acc;
        }, {} as Record<string, boolean>),
        reconnectAttempts: this.reconnectAttempts,
        lastError: error instanceof Error ? error.message : String(error),
      });

      this.logger.error('Failed to setup subscriptions', error instanceof Error ? error : new Error(String(error)));
      throw error;
    }
  }

  /**
   * Sets up WebSocket event handlers with proper error handling
   */
  private setupWebSocketHandlers(): void {
    // Connection events - wrapped with error boundaries
    safeEventListener(this.wsClient, 'connected', async (data) => {
      await this.errorBoundary.wrapAsync(async () => {
        this.logger.info('WebSocket connected', { context: data });

        // Re-subscribe if we have persisted subscriptions
        if (this.config.enableSubscriptionPersistence) {
          const persistedSubscriptions = await this.getPersistedSubscriptions();
          if (persistedSubscriptions.length > 0 && !this.config.enableAutoSubscription) {
            await this.errorBoundary.wrapAsync(
              () => this.setupSubscriptions(),
              {
                name: 'reestablish-subscriptions',
                component: this.componentId,
                category: ErrorCategory.WEBSOCKET,
                severity: ErrorSeverity.HIGH,
                retryable: true,
                maxRetries: 3,
                context: { trigger: 'reconnection' },
              }
            );
          }
        }

        this.emit('websocket-connected', data);
      }, {
        name: 'websocket-connected-handler',
        component: this.componentId,
        category: ErrorCategory.WEBSOCKET,
        severity: ErrorSeverity.HIGH,
        retryable: false,
        context: { data },
      });
    }, {
      name: 'websocket-connected-listener',
      component: this.componentId,
      category: ErrorCategory.WEBSOCKET,
      severity: ErrorSeverity.MEDIUM,
    });

    safeEventListener(this.wsClient, 'disconnected', async (data) => {
      await this.errorBoundary.wrapAsync(async () => {
        this.logger.info('WebSocket disconnected', { context: data });

        await this.updateState({
          isConnected: false,
        });

        this.updateProgress({
          status: 'disconnected',
          messagesReceived: this.messagesReceived,
          messagesProcessed: this.messagesProcessed,
          subscriptionStatus: {},
          reconnectAttempts: this.reconnectAttempts,
        });

        this.emit('websocket-disconnected', data);
      }, {
        name: 'websocket-disconnected-handler',
        component: this.componentId,
        category: ErrorCategory.WEBSOCKET,
        severity: ErrorSeverity.MEDIUM,
        retryable: false,
        context: { data },
      });
    }, {
      name: 'websocket-disconnected-listener',
      component: this.componentId,
      category: ErrorCategory.WEBSOCKET,
      severity: ErrorSeverity.MEDIUM,
    });

    safeEventListener(this.wsClient, 'error', async (error) => {
      await this.errorBoundary.wrapAsync(async () => {
        this.errors++;
        this.logger.error('WebSocket error', error);

        await this.updateState({
          isConnected: false,
        });

        this.emit('websocket-error', error);
      }, {
        name: 'websocket-error-handler',
        component: this.componentId,
        category: ErrorCategory.WEBSOCKET,
        severity: ErrorSeverity.HIGH,
        retryable: false,
        context: { errorMessage: error.message },
      });
    }, {
      name: 'websocket-error-listener',
      component: this.componentId,
      category: ErrorCategory.WEBSOCKET,
      severity: ErrorSeverity.HIGH,
    });

    // Message events - all wrapped with error boundaries
    safeEventListener(this.wsClient, 'market_update', async (message: MarketUpdateMessage) => {
      await this.errorBoundary.wrapAsync(
        () => this.handleMarketUpdate(message),
        {
          name: 'handle-market-update',
          component: this.componentId,
          category: ErrorCategory.BUSINESS,
          severity: ErrorSeverity.MEDIUM,
          retryable: true,
          maxRetries: 2,
          context: { messageId: message?.id, marketId: message?.data?.marketId },
        }
      );
    }, {
      name: 'market-update-listener',
      component: this.componentId,
      category: ErrorCategory.BUSINESS,
      severity: ErrorSeverity.MEDIUM,
    });

    safeEventListener(this.wsClient, 'event_update', async (message: EventUpdateMessage) => {
      await this.errorBoundary.wrapAsync(
        () => this.handleEventUpdate(message),
        {
          name: 'handle-event-update',
          component: this.componentId,
          category: ErrorCategory.BUSINESS,
          severity: ErrorSeverity.MEDIUM,
          retryable: true,
          maxRetries: 2,
          context: { messageId: message?.id },
        }
      );
    }, {
      name: 'event-update-listener',
      component: this.componentId,
      category: ErrorCategory.BUSINESS,
      severity: ErrorSeverity.MEDIUM,
    });

    safeEventListener(this.wsClient, 'price_update', async (message: PriceUpdateMessage) => {
      await this.errorBoundary.wrapAsync(
        () => this.handlePriceUpdate(message),
        {
          name: 'handle-price-update',
          component: this.componentId,
          category: ErrorCategory.BUSINESS,
          severity: ErrorSeverity.LOW,
          retryable: false,
          context: { tokenId: message.data.tokenId },
        }
      );
    }, {
      name: 'price-update-listener',
      component: this.componentId,
      category: ErrorCategory.BUSINESS,
      severity: ErrorSeverity.LOW,
    });

    safeEventListener(this.wsClient, 'resolution_update', async (message: ResolutionUpdateMessage) => {
      await this.errorBoundary.wrapAsync(
        () => this.handleResolutionUpdate(message),
        {
          name: 'handle-resolution-update',
          component: this.componentId,
          category: ErrorCategory.BUSINESS,
          severity: ErrorSeverity.HIGH,
          retryable: true,
          maxRetries: 3,
          context: { messageId: message?.id, marketId: message?.data?.marketId },
        }
      );
    }, {
      name: 'resolution-update-listener',
      component: this.componentId,
      category: ErrorCategory.BUSINESS,
      severity: ErrorSeverity.HIGH,
    });

    safeEventListener(this.wsClient, 'trade_update', async (message: TradeUpdateMessage) => {
      await this.errorBoundary.wrapAsync(
        () => this.handleTradeUpdate(message),
        {
          name: 'handle-trade-update',
          component: this.componentId,
          category: ErrorCategory.BUSINESS,
          severity: ErrorSeverity.LOW,
          retryable: false,
          context: { marketId: message?.data?.marketId },
        }
      );
    }, {
      name: 'trade-update-listener',
      component: this.componentId,
      category: ErrorCategory.BUSINESS,
      severity: ErrorSeverity.LOW,
    });

    safeEventListener(this.wsClient, 'orderbook_update', async (message: OrderBookUpdateMessage) => {
      await this.errorBoundary.wrapAsync(
        () => this.handleOrderBookUpdate(message),
        {
          name: 'handle-orderbook-update',
          component: this.componentId,
          category: ErrorCategory.BUSINESS,
          severity: ErrorSeverity.LOW,
          retryable: false,
          context: { marketId: message?.data?.marketId },
        }
      );
    }, {
      name: 'orderbook-update-listener',
      component: this.componentId,
      category: ErrorCategory.BUSINESS,
      severity: ErrorSeverity.LOW,
    });
  }

  /**
   * Handles market update messages
   */
  private async handleMarketUpdate(message: MarketUpdateMessage): Promise<void> {
    // Validate message structure before accessing properties
    if (!message || !message.data) {
      this.logger.warn('Invalid market update message received', {
        context: { message },
      });
      return;
    }

    await this.incrementAtomicCounter('messagesReceived');

    try {
      const queuedMessage: QueuedMessage = {
        id: `market-update-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
        type: 'market_update',
        data: message.data,
        timestamp: Date.now(),
        attempts: 0,
      };

      if (this.config.enableBatching) {
        this.addToBuffer(queuedMessage);
      } else {
        await this.processMarketUpdateMessage(queuedMessage);
      }

      await this.incrementAtomicCounter('messagesProcessed');
      await this.incrementAtomicCounter('marketsEnqueued');

    } catch (error) {
      await this.incrementAtomicCounter('errors');
      this.logger.error('Failed to handle market update', error instanceof Error ? error : new Error(String(error)), {
        context: {
          messageId: message?.id,
          marketId: message.data?.marketId,
        },
      });
    }

    await this.updateLastMessageTime();
  }

  /**
   * Handles event update messages
   */
  private async handleEventUpdate(message: EventUpdateMessage): Promise<void> {
    // Validate message structure before accessing properties
    if (!message || !message.data) {
      this.logger.warn('Invalid event update message received', {
        context: { message },
      });
      return;
    }

    await this.incrementAtomicCounter('messagesReceived');

    try {
      const queuedMessage: QueuedMessage = {
        id: `event-update-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
        type: 'event_update',
        data: message.data,
        timestamp: Date.now(),
        attempts: 0,
      };

      if (this.config.enableBatching) {
        this.addToBuffer(queuedMessage);
      } else {
        await this.processEventUpdateMessage(queuedMessage);
      }

      await this.incrementAtomicCounter('messagesProcessed');
      await this.incrementAtomicCounter('eventsEnqueued');

    } catch (error) {
      await this.incrementAtomicCounter('errors');
      this.logger.error('Failed to handle event update', error instanceof Error ? error : new Error(String(error)), {
        context: {
          messageId: message?.id,
        },
      });
    }

    await this.updateLastMessageTime();
  }

  /**
   * Handles price update messages
   */
  private async handlePriceUpdate(message: PriceUpdateMessage): Promise<void> {
    // Validate message structure before accessing properties
    if (!message || !message.data) {
      this.logger.warn('Invalid price update message received', {
        context: { message },
      });
      return;
    }

    await this.incrementAtomicCounter('messagesReceived');
    await this.incrementAtomicCounter('priceUpdates');

    try {
      // For now, we'll log price updates but not enqueue them
      // In a production system, you might want to store these in a time-series database
      this.logger.debug('Price update received', {
        context: {
          tokenId: message.data?.tokenId,
          price: message.data?.price,
          change24h: message.data?.change24h,
        },
      });

      await this.incrementAtomicCounter('messagesProcessed');

      // Emit event for external handlers
      this.emit('price-update', message);

    } catch (error) {
      await this.incrementAtomicCounter('errors');
      this.logger.error('Failed to handle price update', error instanceof Error ? error : new Error(String(error)));
    }

    await this.updateLastMessageTime();
  }

  /**
   * Handles resolution update messages
   */
  private async handleResolutionUpdate(message: ResolutionUpdateMessage): Promise<void> {
    // Validate message structure before accessing properties
    if (!message || !message.data) {
      this.logger.warn('Invalid resolution update message received', {
        context: { message },
      });
      return;
    }

    await this.incrementAtomicCounter('messagesReceived');
    await this.incrementAtomicCounter('resolutionUpdates');

    try {
      this.logger.info('Resolution update received', {
        context: {
          marketId: message.data?.marketId,
          eventId: message.data?.eventId,
          outcome: message.data?.outcome,
          resolvedAt: message.data?.resolvedAt ? new Date(message.data.resolvedAt) : undefined,
        },
      });

      // Resolution updates are critical, process immediately
      const queuedMessage: QueuedMessage = {
        id: `resolution-update-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
        type: 'resolution_update',
        data: message.data,
        timestamp: Date.now(),
        attempts: 0,
      };

      // Process immediately regardless of batching settings
      await this.processResolutionUpdateMessage(queuedMessage);

      await this.incrementAtomicCounter('messagesProcessed');

      // Emit event for external handlers
      this.emit('resolution-update', message);

    } catch (error) {
      await this.incrementAtomicCounter('errors');
      this.logger.error('Failed to handle resolution update', error instanceof Error ? error : new Error(String(error)), {
        context: {
          marketId: message.data?.marketId,
        },
      });
    }

    await this.updateLastMessageTime();
  }

  /**
   * Handles trade update messages
   */
  private async handleTradeUpdate(message: TradeUpdateMessage): Promise<void> {
    // Validate message structure before accessing properties
    if (!message || !message.data) {
      this.logger.warn('Invalid trade update message received', {
        context: { message },
      });
      return;
    }

    await this.incrementAtomicCounter('messagesReceived');
    await this.incrementAtomicCounter('tradeUpdates');

    try {
      // For now, we'll log trade updates but not enqueue them
      // In a production system, you might want to store these for analytics
      this.logger.debug('Trade update received', {
        context: {
          marketId: message.data?.marketId,
          price: message.data?.price,
          size: message.data?.size,
          side: message.data?.side,
        },
      });

      await this.incrementAtomicCounter('messagesProcessed');

      // Emit event for external handlers
      this.emit('trade-update', message);

    } catch (error) {
      await this.incrementAtomicCounter('errors');
      this.logger.error('Failed to handle trade update', error instanceof Error ? error : new Error(String(error)));
    }

    await this.updateLastMessageTime();
  }

  /**
   * Handles order book update messages
   */
  private async handleOrderBookUpdate(message: OrderBookUpdateMessage): Promise<void> {
    // Validate message structure before accessing properties
    if (!message || !message.data) {
      this.logger.warn('Invalid order book update message received', {
        context: { message },
      });
      return;
    }

    this.messagesReceived++;

    try {
      // For now, we'll log order book updates but not enqueue them
      // In a production system, you might want to maintain real-time order book state
      this.logger.debug('Order book update received', {
        context: {
          marketId: message.data?.marketId,
          bidCount: message.data?.bids?.length || 0,
          askCount: message.data?.asks?.length || 0,
        },
      });

      await this.incrementAtomicCounter('messagesProcessed');

      // Emit event for external handlers
      this.emit('orderbook-update', message);

    } catch (error) {
      await this.incrementAtomicCounter('errors');
      this.logger.error('Failed to handle order book update', error instanceof Error ? error : new Error(String(error)));
    }

    await this.updateLastMessageTime();
  }

  /**
   * Adds a message to the buffer for batch processing with proper error handling
   */
  private addToBuffer(message: QueuedMessage): void {
    this.messageBuffer.push(message);

    // Start flush timer if not already running - wrapped with error boundary
    if (!this.batchFlushTimer) {
      this.batchFlushTimer = this.timerManager.setTimeout(
        this.errorBoundary.wrapCallback(async () => {
          await this.flushMessageBuffer();
        }, {
          name: 'batch-flush-timeout-callback',
          component: this.componentId,
          category: ErrorCategory.SYSTEM,
          severity: ErrorSeverity.MEDIUM,
          retryable: true,
          maxRetries: 2,
          context: { bufferSize: this.messageBuffer.length },
        }),
        this.config.batchFlushIntervalMs,
        this.componentId,
        'batch-flush'
      );
    }

    // Flush immediately if buffer is full - wrapped with error boundary
    if (this.messageBuffer.length >= this.config.batchSize) {
      this.errorBoundary.wrapAsync(
        () => this.flushMessageBuffer(),
        {
          name: 'immediate-batch-flush',
          component: this.componentId,
          category: ErrorCategory.SYSTEM,
          severity: ErrorSeverity.MEDIUM,
          retryable: true,
          maxRetries: 2,
          context: { bufferSize: this.messageBuffer.length, batchSize: this.config.batchSize },
        }
      ).catch(error => {
        this.logger.error('Failed to flush message buffer immediately', error instanceof Error ? error : new Error(String(error)));
      });
    }
  }

  /**
   * Flushes the message buffer
   */
  private async flushMessageBuffer(): Promise<void> {
    if (this.messageBuffer.length === 0) {
      return;
    }

    if (this.batchFlushTimer) {
      this.timerManager.clearTimeout(this.batchFlushTimer);
      this.batchFlushTimer = null;
    }

    const messages = [...this.messageBuffer];
    this.messageBuffer = [];

    this.logger.debug(`Processing message batch`, {
      context: {
        batchSize: messages.length,
      },
    });

    // Process messages in parallel
    const processingPromises = messages.map(message => {
      switch (message.type) {
        case 'market_update':
          return this.processMarketUpdateMessage(message);
        case 'event_update':
          return this.processEventUpdateMessage(message);
        case 'resolution_update':
          return this.processResolutionUpdateMessage(message);
        default:
          this.logger.warn(`Unknown message type: ${message.type}`);
          return Promise.resolve();
      }
    });

    await Promise.allSettled(processingPromises);
  }

  /**
   * Processes a market update message
   */
  private async processMarketUpdateMessage(message: QueuedMessage): Promise<void> {
    try {
      // Convert the market update data to a PolymarketMarket format
      const marketData = message.data as any;

      // Create a partial market object for processing
      const market: Partial<PolymarketMarket> = {
        id: marketData.marketId,
        event_id: marketData.eventId,
        // Add other necessary fields based on the update data
      };

      const eventId = `event-${marketData.eventId}` as UUIDString;

      await this.marketsQueue.getQueue().add(
        'process-market',
        {
          market,
          eventId,
        } as ProcessMarketData,
        {
          priority: this.config.queuePriority,
          jobId: `live-market-update-${message.id}`,
          delay: 0, // Process immediately
          removeOnComplete: 50,
          removeOnFail: 25,
        }
      );

    } catch (error) {
      this.logger.error('Failed to process market update message', error instanceof Error ? error : new Error(String(error)), {
        context: {
          messageId: message.id,
        },
      });
    }
  }

  /**
   * Processes an event update message
   */
  private async processEventUpdateMessage(message: QueuedMessage): Promise<void> {
    try {
      const eventData = message.data as Partial<PolymarketEvent>;

      await this.eventsQueue.getQueue().add(
        'process-event',
        {
          event: eventData,
        } as ProcessEventData,
        {
          priority: this.config.queuePriority,
          jobId: `live-event-update-${message.id}`,
          delay: 0, // Process immediately
          removeOnComplete: 50,
          removeOnFail: 25,
        }
      );

    } catch (error) {
      this.logger.error('Failed to process event update message', error instanceof Error ? error : new Error(String(error)), {
        context: {
          messageId: message.id,
        },
      });
    }
  }

  /**
   * Processes a resolution update message
   */
  private async processResolutionUpdateMessage(message: QueuedMessage): Promise<void> {
    try {
      const resolutionData = message.data;

      this.logger.info('Processing resolution update', {
        context: {
          marketId: resolutionData.marketId,
          eventId: resolutionData.eventId,
          outcome: resolutionData.outcome,
        },
      });

      // Resolution updates are critical - add to queue with high priority
      await this.marketsQueue.getQueue().add(
        'process-resolution',
        {
          market: { id: resolutionData.marketId } as PolymarketMarket,
          eventId: `event-${resolutionData.eventId}` as UUIDString,
        },
        {
          priority: 1, // Highest priority
          jobId: `live-resolution-${message.id}`,
          delay: 0,
          removeOnComplete: 10,
          removeOnFail: 10,
        }
      );

    } catch (error) {
      this.logger.error('Failed to process resolution update message', error instanceof Error ? error : new Error(String(error)), {
        context: {
          messageId: message.id,
        },
      });
    }
  }

  /**
   * Updates the last message time
   */
  private async updateLastMessageTime(): Promise<void> {
    try {
      const now = new Date();
      await this.updateState({ lastMessageAt: now });
      await this.redisHelper.hset(REDIS_KEYS.LIVE_PROGRESS, 'lastMessageAt', now.toISOString());
    } catch (error) {
      this.logger.error('Failed to update last message time', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Starts the stats update timer using TimerManager with error boundary
   */
  private startStatsUpdateTimer(): void {
    this.statsUpdateTimer = this.timerManager.setInterval(
      this.errorBoundary.wrapCallback(async () => {
        await this.updateStats();
      }, {
        name: 'stats-update-interval-callback',
        component: this.componentId,
        category: ErrorCategory.SYSTEM,
        severity: ErrorSeverity.LOW,
        retryable: true,
        maxRetries: 1,
        context: { interval: 30000 },
      }),
      30000, // Update every 30 seconds
      this.componentId,
      'stats-update'
    );
  }

  /**
   * Updates statistics atomically with concurrent counter updates
   */
  private async updateStats(): Promise<void> {
    try {
      // Use distributed lock to prevent concurrent stats updates
      const lockKey = `${this.statsKey}:lock`;
      await this.atomicStateManager.withLock(lockKey, async () => {
        // First, update counters atomically
        await this.updateAtomicCounters();

        // Then update stats with current values from both memory and atomic counters
        const stats: LiveStats = {
          connectedTime: this.isRunning && this.wsClient.isConnected() ?
            Date.now() - (this.wsClient.getStats().connectionTime?.getTime() || 0) : 0,
          messagesReceived: await this.getAtomicCounter('messagesReceived'),
          messagesProcessed: await this.getAtomicCounter('messagesProcessed'),
          eventsEnqueued: await this.getAtomicCounter('eventsEnqueued'),
          marketsEnqueued: await this.getAtomicCounter('marketsEnqueued'),
          priceUpdates: await this.getAtomicCounter('priceUpdates'),
          tradeUpdates: await this.getAtomicCounter('tradeUpdates'),
          resolutionUpdates: await this.getAtomicCounter('resolutionUpdates'),
          errors: await this.getAtomicCounter('errors'),
          reconnectCount: await this.getAtomicCounter('reconnectAttempts'),
          averageMessageProcessingTime: await this.calculateAtomicAverageProcessingTime(),
        };

        // Update stats atomically
        const result = await this.atomicStateManager.updateState(
          this.statsKey,
          (currentState: LiveStats | null) => {
            // Merge current stats with updates
            const mergedStats = {
              ...(currentState || {
                connectedTime: 0,
                messagesReceived: 0,
                messagesProcessed: 0,
                eventsEnqueued: 0,
                marketsEnqueued: 0,
                priceUpdates: 0,
                tradeUpdates: 0,
                resolutionUpdates: 0,
                errors: 0,
                reconnectCount: 0,
                averageMessageProcessingTime: 0,
              }),
              ...stats,
            };

            // Validate stats consistency
            return this.validateStatsUpdate(mergedStats);
          },
          {
            maxRetries: 6,
            retryDelayMs: 20,
            conflictResolution: 'retry',
            enableValidation: true,
          }
        );

        if (result.success && result.state) {
          this.emit('stats-updated', result.state.data);
        } else {
          this.logger.error('Atomic stats update failed', new Error(result.error || 'Unknown error'), {
            stats,
            conflictDetected: result.conflictDetected,
            retryRecommended: result.retryRecommended,
          });
        }
      }, 5); // 5 second TTL for the lock

    } catch (error) {
      this.logger.error('Failed to update stats atomically', error instanceof Error ? error : new Error(String(error)));
      // Don't throw here to avoid disrupting the live mode operation
    }
  }

  /**
   * Updates atomic counters with current memory values
   */
  private async updateAtomicCounters(): Promise<void> {
    try {
      const updates = [
        ['messagesReceived', this.messagesReceived],
        ['messagesProcessed', this.messagesProcessed],
        ['eventsEnqueued', this.eventsEnqueued],
        ['marketsEnqueued', this.marketsEnqueued],
        ['errors', this.errors],
        ['reconnectAttempts', this.reconnectAttempts],
      ];

      // Update each counter atomically
      for (const [counter, value] of updates) {
        const counterName = String(counter);
        await this.atomicStateManager.incrementCounter(
          `${this.countersKey}:${counterName}`,
          Number(value) - await this.getAtomicCounter(counterName), // Set to exact value
          Number.MAX_SAFE_INTEGER
        );
      }
    } catch (error) {
      this.logger.error('Failed to update atomic counters', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Gets atomic counter value
   */
  private async getAtomicCounter(counterName: string): Promise<number> {
    try {
      const result = await this.atomicStateManager.incrementCounter(
        `${this.countersKey}:${String(counterName)}`,
        0 // No increment, just get current value
      );
      return Number(result.newValue || 0);
    } catch (error) {
      this.logger.error(`Failed to get atomic counter ${counterName}`, error instanceof Error ? error : new Error(String(error)));
      return 0;
    }
  }

  /**
   * Calculates average message processing time atomically
   */
  private async calculateAtomicAverageProcessingTime(): Promise<number> {
    try {
      const totalProcessed = await this.getAtomicCounter('messagesProcessed');
      if (totalProcessed === 0) return 0;

      // This is a simplified calculation - in production you'd track processing times per message
      const totalTime = await this.atomicStateManager.incrementCounter(
        `${this.countersKey}:totalProcessingTime` as string,
        0
      );

      return Number(totalTime || 0) / totalProcessed;
    } catch (error) {
      this.logger.error('Failed to calculate average processing time', error instanceof Error ? error : new Error(String(error)));
      return 0;
    }
  }

  /**
   * Validates stats updates for consistency
   */
  private validateStatsUpdate(stats: LiveStats): LiveStats {
    // Ensure all counts are non-negative
    const numericFields = [
      'messagesReceived', 'messagesProcessed', 'eventsEnqueued', 'marketsEnqueued',
      'priceUpdates', 'tradeUpdates', 'resolutionUpdates', 'errors', 'reconnectCount'
    ];

    for (const field of numericFields) {
      if (stats[field as keyof LiveStats] < 0) {
        stats[field as keyof LiveStats] = 0;
        this.logger.warn(`Invalid negative value for ${field}, reset to 0`);
      }
    }

    // Ensure processing time is reasonable
    if (stats.averageMessageProcessingTime < 0) {
      stats.averageMessageProcessingTime = 0;
    }

    if (stats.averageMessageProcessingTime > 60000) { // Cap at 1 minute
      stats.averageMessageProcessingTime = 60000;
      this.logger.warn('Average processing time capped at 1 minute');
    }

    // Ensure connected time is reasonable
    if (stats.connectedTime < 0) {
      stats.connectedTime = 0;
    }

    return stats;
  }

  /**
   * Increments a counter atomically
   */
  private async incrementAtomicCounter(counterName: string, increment: number = 1): Promise<void> {
    try {
      await this.atomicStateManager.incrementCounter(
        `${this.countersKey}:${String(counterName)}`,
        increment
      );

      // Also update local memory counter for immediate feedback
      switch (counterName) {
        case 'messagesReceived':
          this.messagesReceived += increment;
          break;
        case 'messagesProcessed':
          this.messagesProcessed += increment;
          break;
        case 'eventsEnqueued':
          this.eventsEnqueued += increment;
          break;
        case 'marketsEnqueued':
          this.marketsEnqueued += increment;
          break;
        case 'errors':
          this.errors += increment;
          break;
        case 'reconnectAttempts':
          this.reconnectAttempts += increment;
          break;
        case 'priceUpdates':
          // This is tracked only in atomic storage
          break;
        case 'tradeUpdates':
          // This is tracked only in atomic storage
          break;
        case 'resolutionUpdates':
          // This is tracked only in atomic storage
          break;
      }
    } catch (error) {
      this.logger.error(`Failed to increment atomic counter ${counterName}`, error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Clears all timers using TimerManager
   */
  private clearTimers(): void {
    // Clear specific timer references
    if (this.statsUpdateTimer) {
      this.timerManager.clearInterval(this.statsUpdateTimer);
      this.statsUpdateTimer = null;
    }

    if (this.batchFlushTimer) {
      this.timerManager.clearTimeout(this.batchFlushTimer);
      this.batchFlushTimer = null;
    }

    // Clear all component timers as fallback
    this.timerManager.clearComponentTimers(this.componentId);
  }

  /**
   * Updates the live state in Redis
   */
  private async updateState(state: Partial<LiveState>): Promise<void> {
    try {
      const currentState = await this.getState();
      const newState = { ...currentState, ...state };

      await this.redisHelper.set(REDIS_KEYS.LIVE_STATE, JSON.stringify({
        ...newState,
        subscriptions: Array.from(newState.subscriptions),
      }));
    } catch (error) {
      this.logger.error('Failed to update live state', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Gets the current live state from Redis
   */
  async getState(): Promise<LiveState> {
    try {
      const stateData = await this.redisHelper.get(REDIS_KEYS.LIVE_STATE);

      if (!stateData) {
        return {
          isRunning: false,
          isConnected: false,
          subscriptions: new Set(),
        };
      }

      const state = JSON.parse(stateData) as any;

      // Convert dates back to Date objects
      if (state.startedAt) state.startedAt = new Date(state.startedAt);
      if (state.connectedAt) state.connectedAt = new Date(state.connectedAt);
      if (state.lastMessageAt) state.lastMessageAt = new Date(state.lastMessageAt);

      return {
        ...state,
        subscriptions: new Set(state.subscriptions || []),
      };
    } catch (error) {
      this.logger.error('Failed to get live state', error instanceof Error ? error : new Error(String(error)));
      return {
        isRunning: false,
        isConnected: false,
        subscriptions: new Set(),
      };
    }
  }

  /**
   * Updates the progress in Redis
   */
  private async updateProgress(progress: Partial<LiveProgress>): Promise<void> {
    try {
      const currentProgress = await this.getProgress();
      const newProgress = { ...currentProgress, ...progress };

      await this.redisHelper.set(REDIS_KEYS.LIVE_PROGRESS, JSON.stringify(newProgress));
      this.emit('progress-updated', newProgress);
    } catch (error) {
      this.logger.error('Failed to update progress', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Gets the current progress from Redis
   */
  async getProgress(): Promise<LiveProgress> {
    try {
      const progressData = await this.redisHelper.get(REDIS_KEYS.LIVE_PROGRESS);

      if (!progressData) {
        return {
          status: 'disconnected',
          messagesReceived: 0,
          messagesProcessed: 0,
          subscriptionStatus: {},
          reconnectAttempts: 0,
        };
      }

      const progress = JSON.parse(progressData) as LiveProgress;

      // Convert dates back to Date objects
      if (progress.connectedAt) progress.connectedAt = new Date(progress.connectedAt);
      if (progress.lastMessageAt) progress.lastMessageAt = new Date(progress.lastMessageAt);

      return progress;
    } catch (error) {
      this.logger.error('Failed to get progress', error instanceof Error ? error : new Error(String(error)));
      return {
        status: 'error',
        messagesReceived: 0,
        messagesProcessed: 0,
        subscriptionStatus: {},
        reconnectAttempts: 0,
        lastError: 'Failed to get progress',
      };
    }
  }

  /**
   * Sets the session ID
   */
  private async setSessionId(sessionId: string): Promise<void> {
    try {
      await this.redisHelper.set(REDIS_KEYS.SESSION_ID, sessionId);
    } catch (error) {
      this.logger.error('Failed to set session ID', error instanceof Error ? error : new Error(String(error)));
    }
  }

  /**
   * Gets the current session ID
   */
  async getSessionId(): Promise<string | null> {
    try {
      return await this.redisHelper.get(REDIS_KEYS.SESSION_ID);
    } catch (error) {
      this.logger.error('Failed to get session ID', error instanceof Error ? error : new Error(String(error)));
      return null;
    }
  }

  /**
   * Gets persisted subscriptions
   */
  private async getPersistedSubscriptions(): Promise<string[]> {
    try {
      const subscriptionsData = await this.redisHelper.get(REDIS_KEYS.SUBSCRIPTIONS);
      return subscriptionsData ? JSON.parse(subscriptionsData) : [];
    } catch (error) {
      this.logger.error('Failed to get persisted subscriptions', error instanceof Error ? error : new Error(String(error)));
      return [];
    }
  }

  /**
   * Gets comprehensive statistics
   */
  async getStats(): Promise<{
    state: LiveState;
    progress?: LiveProgress;
    stats?: LiveStats;
    wsStats: any;
    queueStats: {
      events: any;
      markets: any;
    };
  }> {
    const [state, progress, versionedStats, wsStats, eventsStats, marketsStats] = await Promise.all([
      this.getState(),
      this.getProgress(),
      this.atomicStateManager.getState<LiveStats>(this.statsKey),
      this.wsClient.getStats(),
      this.eventsQueue.getQueueStats(),
      this.marketsQueue.getQueueStats(),
    ]);

    const stats = versionedStats?.data;

    return {
      state,
      progress,
      stats,
      wsStats,
      queueStats: {
        events: eventsStats,
        markets: marketsStats,
      },
    };
  }

  /**
   * Manually subscribe to a channel
   */
  async subscribeToChannel(channel: string): Promise<void> {
    try {
      await this.wsClient.subscribe(channel);

      const currentState = await this.getState();
      currentState.subscriptions.add(channel);
      await this.updateState({ subscriptions: currentState.subscriptions });

      this.logger.info(`Manually subscribed to channel: ${channel}`);
    } catch (error) {
      this.logger.error('Failed to subscribe to channel', error instanceof Error ? error : new Error(String(error)), {
        context: { channel },
      });
      throw error;
    }
  }

  /**
   * Manually unsubscribe from a channel
   */
  async unsubscribeFromChannel(channel: string): Promise<void> {
    try {
      await this.wsClient.unsubscribe(channel);

      const currentState = await this.getState();
      currentState.subscriptions.delete(channel);
      await this.updateState({ subscriptions: currentState.subscriptions });

      this.logger.info(`Manually unsubscribed from channel: ${channel}`);
    } catch (error) {
      this.logger.error('Failed to unsubscribe from channel', error instanceof Error ? error : new Error(String(error)), {
        context: { channel },
      });
      throw error;
    }
  }

  /**
   * Checks if live mode is currently running
   */
  isCurrentlyRunning(): boolean {
    return this.isRunning;
  }

  /**
   * Checks if WebSocket is connected
   */
  isWebSocketConnected(): boolean {
    return this.wsClient.isConnected();
  }

  /**
   * Gets the current session ID
   */
  getCurrentSessionId(): string | null {
    return this.sessionId;
  }

  /**
   * Cleanup method to close resources
   */
  async close(): Promise<void> {
    this.logger.info('Closing live mode');

    if (this.isRunning) {
      await this.stop();
    }

    // Clear all timers associated with this component
    this.timerManager.clearComponentTimers(this.componentId);

    await Promise.all([
      this.eventsQueue.close(),
      this.marketsQueue.close(),
    ]);

    this.emit('closed');
  }
}

// =============================================================================
// Factory Functions
// =============================================================================

/**
 * Creates a new live mode instance
 */
export function createLiveMode(config?: Partial<LiveConfig>, eventsQueue?: EventsQueue, marketsQueue?: MarketsQueue): LiveMode {
  return new LiveMode(config, eventsQueue, marketsQueue);
}

// =============================================================================
// Export
// =============================================================================

export default {
  LiveMode,
  createLiveMode,
};
/**
 * Polymarket WebSocket client for real-time updates
 * Provides production-ready WebSocket integration with reconnection, message parsing, and event handling
 */

import WebSocket, { WebSocket as WebSocketType } from 'ws';
import { EventEmitter } from 'events';
import { createApiConfig, getEnv } from '../config/env';
import { logger, createComponentLogger } from '../utils/logger';
import { retry, CircuitBreaker, defaultRetryCondition } from '../utils/retry';
import { sleep } from '../utils/sleep';
import { PolymarketEvent, PolymarketMarket, IngestionError } from '../types';
import { getTimerManager } from '../utils/timer-manager';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface WebSocketConfig {
  url: string;
  reconnect: boolean;
  maxReconnectAttempts: number;
  reconnectDelay: number;
  maxReconnectDelay: number;
  heartbeatInterval: number;
  heartbeatTimeout: number;
  connectionTimeout: number;
  messageTimeout: number;
}

export interface WebSocketMessage {
  type: string;
  channel: string;
  data: any;
  timestamp: number;
  id?: string;
}

export interface MarketUpdateMessage extends WebSocketMessage {
  type: 'market_update';
  data: {
    marketId: string;
    eventId: string;
    price: number;
    volume?: number;
    liquidity?: number;
    timestamp: number;
  };
}

export interface EventUpdateMessage extends WebSocketMessage {
  type: 'event_update';
  data: Partial<PolymarketEvent>;
}

export interface PriceUpdateMessage extends WebSocketMessage {
  type: 'price_update';
  data: {
    tokenId: string;
    price: number;
    change24h?: number;
    volume24h?: number;
    timestamp: number;
  };
}

export interface OrderBookUpdateMessage extends WebSocketMessage {
  type: 'orderbook_update';
  data: {
    marketId: string;
    bids: Array<{ price: number; size: number }>;
    asks: Array<{ price: number; size: number }>;
    timestamp: number;
  };
}

export interface TradeUpdateMessage extends WebSocketMessage {
  type: 'trade_update';
  data: {
    marketId: string;
    price: number;
    size: number;
    side: 'buy' | 'sell';
    timestamp: number;
    tradeId?: string;
  };
}

export interface ResolutionUpdateMessage extends WebSocketMessage {
  type: 'resolution_update';
  data: {
    marketId: string;
    eventId: string;
    outcome: string;
    resolvedAt: number;
    resolvedBy?: string;
  };
}

export interface WebSocketStats {
  connected: boolean;
  connectionTime?: Date;
  lastMessageTime?: Date;
  messagesReceived: number;
  messagesSent: number;
  reconnectionAttempts: number;
  lastError?: string;
  uptime: number;
}

export type WebSocketMessageType =
  | 'market_update'
  | 'event_update'
  | 'price_update'
  | 'orderbook_update'
  | 'trade_update'
  | 'resolution_update'
  | 'heartbeat'
  | 'error'
  | 'connected'
  | 'disconnected';

export type WebSocketEventHandler<T = any> = (data: T) => void | Promise<void>;

// =============================================================================
// Memory Management Constants
// =============================================================================

export const WS_MEMORY_CONSTANTS = {
  MAX_MESSAGE_QUEUE_SIZE: 1000,
  MAX_SUBSCRIPTIONS: 100,
  MEMORY_CHECK_INTERVAL: 30000, // 30 seconds
  MEMORY_PRESSURE_THRESHOLD: 100 * 1024 * 1024, // 100MB
  CLEANUP_BATCH_SIZE: 100,
} as const;

export interface QueuedMessage extends WebSocketMessage {
  id: string;
  createdAt: number;
  retryCount: number;
}

export interface MemoryStats {
  queueSize: number;
  maxQueueSize: number;
  droppedMessages: number;
  memoryUsage: NodeJS.MemoryUsage;
  lastMemoryCheck: Date;
}

export interface EventListenerInfo {
  event: string;
  listener: Function;
  once: boolean;
}

// =============================================================================
// WebSocket Client Implementation
// =============================================================================

export class PolymarketWebSocketClient extends EventEmitter {
  private ws: WebSocket | null = null;
  private config: WebSocketConfig;
  private stats: WebSocketStats;
  private timerManager = getTimerManager();
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private heartbeatTimeoutTimer: NodeJS.Timeout | null = null;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private memoryCheckTimer: NodeJS.Timeout | null = null;
  private messageQueue: QueuedMessage[] = [];
  private isConnecting = false;
  private isManualClose = false;
  private isDestroyed = false;
  private circuitBreaker: CircuitBreaker;
  private logger = createComponentLogger('polymarket-ws');
  private subscriptions: Set<string> = new Set();
  private eventListeners: Map<string, Set<EventListenerInfo>> = new Map();
  private memoryStats: MemoryStats = {
    queueSize: 0,
    maxQueueSize: 0,
    droppedMessages: 0,
    memoryUsage: process.memoryUsage(),
    lastMemoryCheck: new Date(),
  };
  private messageIdCounter = 0;
  private componentId = 'polymarket-websocket';

  constructor(config?: Partial<WebSocketConfig>) {
    super();

    const env = getEnv();
    const apiConfig = createApiConfig();

    this.config = {
      url: config?.url || this.getWebSocketUrl(),
      reconnect: config?.reconnect ?? true,
      maxReconnectAttempts: config?.maxReconnectAttempts ?? 10,
      reconnectDelay: config?.reconnectDelay ?? 1000,
      maxReconnectDelay: config?.maxReconnectDelay ?? 30000,
      heartbeatInterval: config?.heartbeatInterval ?? 30000, // 30 seconds
      heartbeatTimeout: config?.heartbeatTimeout ?? 10000, // 10 seconds
      connectionTimeout: config?.connectionTimeout ?? 15000, // 15 seconds
      messageTimeout: config?.messageTimeout ?? 5000, // 5 seconds
    };

    this.stats = {
      connected: false,
      messagesReceived: 0,
      messagesSent: 0,
      reconnectionAttempts: 0,
      uptime: 0,
    };

    this.circuitBreaker = new CircuitBreaker({
      failureThreshold: 5,
      resetTimeout: 60000, // 1 minute
      name: 'websocket-circuit-breaker',
      onStateChange: (oldState, newState) => {
        this.logger.info('WebSocket circuit breaker state changed', {
          context: { oldState, newState },
        });
      },
    });

    // Override EventEmitter methods to track listeners
    this.setupListenerTracking();

    // Start memory monitoring
    this.startMemoryMonitoring();

    this.logger.info('Polymarket WebSocket client initialized', {
      context: {
        url: this.config.url,
        reconnect: this.config.reconnect,
        maxReconnectAttempts: this.config.maxReconnectAttempts,
        maxQueueSize: WS_MEMORY_CONSTANTS.MAX_MESSAGE_QUEUE_SIZE,
      },
    });
  }

  /**
   * Connects to the WebSocket
   */
  async connect(): Promise<void> {
    if (this.isDestroyed) {
      throw new IngestionError('WebSocket client has been destroyed', 'WEBSOCKET_DESTROYED');
    }

    if (this.isConnecting || this.isConnected()) {
      return;
    }

    this.isConnecting = true;
    this.isManualClose = false;

    try {
      await this.circuitBreaker.execute(async () => {
        await this.performConnection();
      });

      this.isConnecting = false;

    } catch (error) {
      this.isConnecting = false;
      this.logger.error('Failed to connect to WebSocket', error instanceof Error ? error : new Error(String(error)));

      if (this.config.reconnect && !this.isManualClose) {
        this.scheduleReconnect();
      }

      throw error;
    }
  }

  /**
   * Completely destroys the WebSocket client and cleans up all resources
   */
  async destroy(): Promise<void> {
    if (this.isDestroyed) {
      return;
    }

    this.isDestroyed = true;
    this.isManualClose = true;

    this.logger.info('Destroying WebSocket client and cleaning up resources');

    try {
      // Clear all timers using TimerManager
      this.clearTimers();

      // Clear all component timers as additional safety
      this.timerManager.clearComponentTimers(this.componentId);

      // Close WebSocket if connected
      if (this.ws) {
        try {
          if (this.ws.readyState === WebSocketType.OPEN || this.ws.readyState === WebSocketType.CONNECTING) {
            this.ws.close(1000, 'Client destroyed');
          }
        } catch (error) {
          this.logger.error('Error closing WebSocket during destroy', error instanceof Error ? error : new Error(String(error)));
        }
        this.ws = null;
      }

      // Clear all collections
      this.messageQueue = [];
      this.subscriptions.clear();

      // Remove all event listeners
      this.removeAllEventListeners();

      // Reset stats
      this.stats.connected = false;
      this.stats.connectionTime = undefined;

      this.logger.info('WebSocket client destroyed successfully');
    } catch (error) {
      this.logger.error('Error during WebSocket destroy', error instanceof Error ? error : new Error(String(error)));
      // Ensure timer cleanup happens even if destroy fails
      try {
        this.timerManager.clearComponentTimers(this.componentId);
      } catch (cleanupError) {
        this.logger.error('Error during timer cleanup in destroy', cleanupError instanceof Error ? cleanupError : new Error(String(cleanupError)));
      }
      throw error;
    }
  }

  /**
   * Gets memory statistics
   */
  getMemoryStats(): MemoryStats {
    return {
      ...this.memoryStats,
      queueSize: this.messageQueue.length,
      maxQueueSize: this.memoryStats.maxQueueSize,
      droppedMessages: this.memoryStats.droppedMessages,
      memoryUsage: process.memoryUsage(),
      lastMemoryCheck: new Date(),
    };
  }

  /**
   * Forces garbage collection and memory cleanup
   */
  forceCleanup(): void {
    // Clean up expired messages from queue
    this.cleanupMessageQueue();

    // Remove event listeners for destroyed events
    this.cleanupEventListeners();

    // Trigger garbage collection if available
    if (global.gc) {
      global.gc();
    }

    this.logger.debug('Force cleanup completed', {
      context: {
        queueSize: this.messageQueue.length,
        listenerCount: this.getTotalListenerCount(),
        memoryUsage: process.memoryUsage(),
      },
    });
  }

  /**
   * Disconnects from the WebSocket
   */
  async disconnect(): Promise<void> {
    if (this.isDestroyed) {
      return;
    }

    this.isManualClose = true;

    try {
      // Clear all timers using TimerManager
      this.clearTimers();

      // Clear all component timers as additional safety
      this.timerManager.clearComponentTimers(this.componentId);

      // Close WebSocket if connected
      if (this.ws) {
        try {
          if (this.ws.readyState === WebSocketType.OPEN || this.ws.readyState === WebSocketType.CONNECTING) {
            this.ws.close(1000, 'Manual disconnect');
          }
        } catch (error) {
          this.logger.error('Error closing WebSocket during disconnect', error instanceof Error ? error : new Error(String(error)));
        }
        this.ws = null;
      }

      // Clear message queue on disconnect
      this.messageQueue = [];

      this.stats.connected = false;
      this.stats.connectionTime = undefined;

      this.logger.info('WebSocket disconnected manually');

      this.emit('disconnected');
    } catch (error) {
      this.logger.error('Error during WebSocket disconnect', error instanceof Error ? error : new Error(String(error)));
      // Ensure timer cleanup happens even if disconnect fails
      try {
        this.timerManager.clearComponentTimers(this.componentId);
      } catch (cleanupError) {
        this.logger.error('Error during timer cleanup in disconnect', cleanupError instanceof Error ? cleanupError : new Error(String(cleanupError)));
      }
      throw error;
    }
  }

  /**
   * Subscribes to a channel
   */
  async subscribe(channel: string): Promise<void> {
    if (!this.isConnected()) {
      throw new IngestionError('WebSocket is not connected', 'WEBSOCKET_NOT_CONNECTED');
    }

    const message: WebSocketMessage = {
      type: 'subscribe',
      channel,
      timestamp: Date.now(),
      data: null,
    };

    await this.sendMessage(message);
    this.subscriptions.add(channel);

    this.logger.debug(`Subscribed to channel: ${channel}`);
  }

  /**
   * Unsubscribes from a channel
   */
  async unsubscribe(channel: string): Promise<void> {
    if (!this.isConnected()) {
      return;
    }

    const message: WebSocketMessage = {
      type: 'unsubscribe',
      channel,
      timestamp: Date.now(),
      data: null,
    };

    await this.sendMessage(message);
    this.subscriptions.delete(channel);

    this.logger.debug(`Unsubscribed from channel: ${channel}`);
  }

  /**
   * Subscribes to market updates
   */
  async subscribeToMarkets(marketIds: string[]): Promise<void> {
    await this.subscribe(`markets:${marketIds.join(',')}`);
  }

  /**
   * Subscribes to event updates
   */
  async subscribeToEvents(eventIds: string[]): Promise<void> {
    await this.subscribe(`events:${eventIds.join(',')}`);
  }

  /**
   * Subscribes to all market updates
   */
  async subscribeToAllMarkets(): Promise<void> {
    await this.subscribe('markets:all');
  }

  /**
   * Subscribes to all event updates
   */
  async subscribeToAllEvents(): Promise<void> {
    await this.subscribe('events:all');
  }

  /**
   * Sends a message to the WebSocket
   */
  async sendMessage(message: WebSocketMessage): Promise<void> {
    if (this.isDestroyed) {
      throw new IngestionError('WebSocket client has been destroyed', 'WEBSOCKET_DESTROYED');
    }

    if (!this.isConnected()) {
      // Queue the message if not connected
      this.queueMessage(message);
      return;
    }

    try {
      const messageStr = JSON.stringify(message);

      await retry(
        async () => {
          return new Promise<void>((resolve, reject) => {
            if (!this.ws || this.ws.readyState !== WebSocketType.OPEN) {
              reject(new IngestionError('WebSocket is not open', 'WEBSOCKET_NOT_OPEN'));
              return;
            }

            try {
              this.ws.send(messageStr);
              resolve();
            } catch (error) {
              reject(error);
            }
          });
        },
        {
          maxAttempts: 3,
          baseDelay: 100,
          name: 'websocket-send-message',
        }
      );

      this.stats.messagesSent++;

      this.logger.debug('Message sent', {
        context: {
          type: message?.type,
          channel: message?.channel,
          messageId: message?.id,
        },
      });

    } catch (error) {
      this.logger.error('Failed to send message', error instanceof Error ? error : new Error(String(error)), {
        context: {
          messageType: message?.type,
          channel: message?.channel,
        },
      });

      throw error;
    }
  }

  /**
   * Checks if the WebSocket is connected
   */
  isConnected(): boolean {
    return this.ws?.readyState === WebSocketType.OPEN && this.stats.connected;
  }

  /**
   * Gets connection statistics
   */
  getStats(): WebSocketStats {
    const now = Date.now();
    const uptime = this.stats.connectionTime ? now - this.stats.connectionTime.getTime() : 0;

    return {
      ...this.stats,
      uptime,
    };
  }

  /**
   * Gets circuit breaker statistics
   */
  getCircuitBreakerStats() {
    return this.circuitBreaker.getStats();
  }

  /**
   * Forces circuit breaker into a specific state
   */
  forceCircuitBreakerState(state: 'closed' | 'open' | 'half-open'): void {
    this.circuitBreaker.forceState(state);
    this.logger.info(`WebSocket circuit breaker forced to ${state} state`);
  }

  /**
   * Event handlers
   */

  /**
   * Register event handler for market updates
   */
  onMarketUpdate(handler: WebSocketEventHandler<MarketUpdateMessage>): void {
    this.on('market_update', handler);
  }

  /**
   * Register event handler for event updates
   */
  onEventUpdate(handler: WebSocketEventHandler<EventUpdateMessage>): void {
    this.on('event_update', handler);
  }

  /**
   * Register event handler for price updates
   */
  onPriceUpdate(handler: WebSocketEventHandler<PriceUpdateMessage>): void {
    this.on('price_update', handler);
  }

  /**
   * Register event handler for order book updates
   */
  onOrderBookUpdate(handler: WebSocketEventHandler<OrderBookUpdateMessage>): void {
    this.on('orderbook_update', handler);
  }

  /**
   * Register event handler for trade updates
   */
  onTradeUpdate(handler: WebSocketEventHandler<TradeUpdateMessage>): void {
    this.on('trade_update', handler);
  }

  /**
   * Register event handler for resolution updates
   */
  onResolutionUpdate(handler: WebSocketEventHandler<ResolutionUpdateMessage>): void {
    this.on('resolution_update', handler);
  }

  /**
   * Register event handler for connection events
   */
  onConnected(handler: WebSocketEventHandler<{ url: string }>): void {
    this.on('connected', handler);
  }

  /**
   * Register event handler for disconnection events
   */
  onDisconnected(handler: WebSocketEventHandler<{ code?: number; reason?: string }>): void {
    this.on('disconnected', handler);
  }

  /**
   * Register event handler for error events
   */
  onError(handler: WebSocketEventHandler<Error>): void {
    this.on('error', handler);
  }

  /**
   * Private methods
   */

  /**
   * Performs the actual WebSocket connection
   */
  private async performConnection(): Promise<void> {
    return new Promise((resolve, reject) => {
      const connectionTimer = setTimeout(() => {
        reject(new IngestionError('Connection timeout', 'WEBSOCKET_CONNECTION_TIMEOUT'));
      }, this.config.connectionTimeout);

      this.ws = new WebSocketType(this.config.url) as any;

      this.ws.on('open', () => {
        clearTimeout(connectionTimer);

        this.stats.connected = true;
        this.stats.connectionTime = new Date();
        this.stats.reconnectionAttempts = 0;

        this.logger.info('WebSocket connected', {
          context: {
            url: this.config.url,
            connectionTime: this.stats.connectionTime,
          },
        });

        this.startHeartbeat();
        this.processMessageQueue();
        this.emit('connected', { url: this.config.url });
        resolve();
      });

      this.ws.on('message', (data: WebSocket.Data) => {
        this.handleMessage(data);
      });

      this.ws.on('close', (code: number, reason: string) => {
        clearTimeout(connectionTimer);

        this.stats.connected = false;
        this.clearTimers();

        this.logger.info('WebSocket connection closed', {
          context: {
            code,
            reason,
            wasManual: this.isManualClose,
          },
        });

        this.emit('disconnected', { code, reason });

        if (this.config.reconnect && !this.isManualClose) {
          this.scheduleReconnect();
        }
      });

      this.ws.on('error', (error: Error) => {
        clearTimeout(connectionTimer);

        this.stats.lastError = error.message;

        this.logger.error('WebSocket error', error);

        this.emit('error', error);

        if (!this.isManualClose) {
          reject(error);
        }
      });
    });
  }

  /**
   * Handles incoming WebSocket messages
   */
  private async handleMessage(data: WebSocket.Data): Promise<void> {
    try {
      const message: WebSocketMessage = JSON.parse(data.toString());

      // Validate message structure before accessing properties
      if (!message || typeof message !== 'object') {
        this.logger.warn('Invalid message structure received', {
          context: { data: data.toString().substring(0, 100) },
        });
        return;
      }

      this.stats.messagesReceived++;
      this.stats.lastMessageTime = new Date();

      this.logger.debug('Message received', {
        context: {
          type: message?.type,
          channel: message?.channel,
          messageId: message?.id,
        },
      });

      // Handle different message types with validation
      const messageType = message?.type;
      if (!messageType) {
        this.logger.warn('Message missing type field', {
          context: { message },
        });
        return;
      }

      switch (messageType) {
        case 'market_update':
          this.emit('market_update', message as MarketUpdateMessage);
          break;

        case 'event_update':
          this.emit('event_update', message as EventUpdateMessage);
          break;

        case 'price_update':
          this.emit('price_update', message as PriceUpdateMessage);
          break;

        case 'orderbook_update':
          this.emit('orderbook_update', message as OrderBookUpdateMessage);
          break;

        case 'trade_update':
          this.emit('trade_update', message as TradeUpdateMessage);
          break;

        case 'resolution_update':
          this.emit('resolution_update', message as ResolutionUpdateMessage);
          break;

        case 'heartbeat':
          this.handleHeartbeat(message);
          break;

        case 'subscribe_ack':
          this.logger.debug('Subscription acknowledged', {
            context: {
              channel: message?.channel,
            },
          });
          break;

        case 'unsubscribe_ack':
          this.logger.debug('Unsubscription acknowledged', {
            context: {
              channel: message?.channel,
            },
          });
          break;

        case 'error':
          this.logger.warn('WebSocket error message received', {
            context: {
              message: message?.data,
            },
          });
          this.emit('error', new IngestionError(message?.data?.message || 'WebSocket error', 'WEBSOCKET_MESSAGE_ERROR'));
          break;

        default:
          this.logger.debug('Unknown message type received', {
            context: {
              type: messageType,
              channel: message?.channel,
            },
          });
          break;
      }

    } catch (error) {
      this.logger.error('Failed to parse WebSocket message', error instanceof Error ? error : new Error(String(error)), {
        context: {
          data: data.toString().substring(0, 100),
        },
      });
    }
  }

  /**
   * Handles heartbeat messages
   */
  private handleHeartbeat(message: WebSocketMessage): void {
    this.logger.debug('Heartbeat received', {
      context: {
        timestamp: message?.timestamp,
      },
    });

    // Reset heartbeat timeout
    if (this.heartbeatTimeoutTimer) {
      this.timerManager.clearTimeout(this.heartbeatTimeoutTimer);
    }

    this.heartbeatTimeoutTimer = this.timerManager.setTimeout(
      () => {
        this.logger.warn('Heartbeat timeout');
        this.handleConnectionLoss();
      },
      this.config.heartbeatTimeout,
      this.componentId,
      'heartbeat-timeout'
    );

    // Send heartbeat response
    this.sendMessage({
      type: 'heartbeat_response',
      channel: 'heartbeat',
      timestamp: Date.now(),
      data: null,
    }).catch(error => {
      this.logger.error('Failed to send heartbeat response', error);
    });
  }

  /**
   * Starts the heartbeat interval using TimerManager
   */
  private startHeartbeat(): void {
    this.heartbeatTimer = this.timerManager.setInterval(
      () => {
        if (this.isConnected()) {
          this.sendMessage({
            type: 'heartbeat',
            channel: 'heartbeat',
            timestamp: Date.now(),
            data: null,
          }).catch(error => {
            this.logger.error('Failed to send heartbeat', error);
          });
        }
      },
      this.config.heartbeatInterval,
      this.componentId,
      'heartbeat'
    );
  }

  /**
   * Clears all timers using TimerManager
   */
  private clearTimers(): void {
    // Clear specific timer references
    if (this.heartbeatTimer) {
      this.timerManager.clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }

    if (this.heartbeatTimeoutTimer) {
      this.timerManager.clearTimeout(this.heartbeatTimeoutTimer);
      this.heartbeatTimeoutTimer = null;
    }

    if (this.reconnectTimer) {
      this.timerManager.clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }

    if (this.memoryCheckTimer) {
      this.timerManager.clearInterval(this.memoryCheckTimer);
      this.memoryCheckTimer = null;
    }

    // Clear all component timers as fallback
    this.timerManager.clearComponentTimers(this.componentId);
  }

  /**
   * Handles connection loss
   */
  private handleConnectionLoss(): void {
    this.stats.connected = false;
    this.clearTimers();

    if (this.ws) {
      this.ws.terminate();
      this.ws = null;
    }

    this.emit('disconnected', { code: 1006, reason: 'Connection lost' });

    if (this.config.reconnect && !this.isManualClose) {
      this.scheduleReconnect();
    }
  }

  /**
   * Schedules a reconnection attempt
   */
  private scheduleReconnect(): void {
    if (this.stats.reconnectionAttempts >= this.config.maxReconnectAttempts) {
      this.logger.error('Max reconnection attempts reached', {
        context: {
          attempts: this.stats.reconnectionAttempts,
          maxAttempts: this.config.maxReconnectAttempts,
        },
      });
      return;
    }

    const delay = Math.min(
      this.config.reconnectDelay * Math.pow(2, this.stats.reconnectionAttempts),
      this.config.maxReconnectDelay
    );

    this.stats.reconnectionAttempts++;

    this.logger.info(`Scheduling reconnection attempt ${this.stats.reconnectionAttempts}`, {
      context: {
        delay,
        attempts: this.stats.reconnectionAttempts,
        maxAttempts: this.config.maxReconnectAttempts,
      },
    });

    this.reconnectTimer = this.timerManager.setTimeout(
      async () => {
        try {
          await this.connect();
        } catch (error) {
          this.logger.error('Reconnection attempt failed', error instanceof Error ? error : new Error(String(error)));
        }
      },
      delay,
      this.componentId,
      'reconnect'
    );
  }

  /**
   * Processes queued messages after reconnection
   */
  private async processMessageQueue(): Promise<void> {
    if (this.messageQueue.length === 0) {
      return;
    }

    this.logger.info(`Processing ${this.messageQueue.length} queued messages`);

    const queue = [...this.messageQueue];
    this.messageQueue = [];

    for (const queuedMessage of queue) {
      try {
        await this.sendDirectMessage(queuedMessage);
      } catch (error) {
        this.logger.error('Failed to send queued message', error instanceof Error ? error : new Error(String(error)), {
          context: {
            messageId: queuedMessage.id,
            messageType: queuedMessage.type,
            channel: queuedMessage.channel,
            retryCount: queuedMessage.retryCount,
          },
        });

        // Re-queue messages that failed with retry count below threshold
        if (queuedMessage.retryCount < 3) {
          queuedMessage.retryCount++;
          this.messageQueue.push(queuedMessage);
        }
      }
    }
  }

  /**
   * Sends a message directly to the WebSocket without queuing
   */
  private async sendDirectMessage(message: QueuedMessage): Promise<void> {
    if (!this.isConnected()) {
      throw new IngestionError('WebSocket is not connected', 'WEBSOCKET_NOT_CONNECTED');
    }

    const messageStr = JSON.stringify({
      type: message.type,
      channel: message.channel,
      data: message.data,
      timestamp: message.timestamp,
      id: message.id,
    });

    await retry(
      async () => {
        return new Promise<void>((resolve, reject) => {
          if (!this.ws || this.ws.readyState !== WebSocketType.OPEN) {
            reject(new IngestionError('WebSocket is not open', 'WEBSOCKET_NOT_OPEN'));
            return;
          }

          try {
            this.ws.send(messageStr);
            resolve();
          } catch (error) {
            reject(error);
          }
        });
      },
      {
        maxAttempts: 3,
        baseDelay: 100,
        name: 'websocket-send-direct-message',
      }
    );

    this.stats.messagesSent++;
  }

  /**
   * Gets the WebSocket URL from configuration
   */
  private getWebSocketUrl(): string {
    const env = getEnv();
    const apiConfig = createApiConfig();

    // Use the configured WebSocket URL directly
    return apiConfig.polymarket.wsUrl;
  }

  /**
   * Sets up event listener tracking by overriding EventEmitter methods
   */
  private setupListenerTracking(): void {
    const originalOn = this.on.bind(this);
    const originalAddListener = this.addListener.bind(this);
    const originalOnce = this.once.bind(this);
    const originalRemoveListener = this.removeListener.bind(this);
    const originalOff = this.off.bind(this);
    const originalRemoveAllListeners = this.removeAllListeners.bind(this);

    this.on = (event: string, listener: Function) => {
      this.trackListener(event, listener, false);
      return originalOn(event, listener);
    };

    this.addListener = (event: string, listener: Function) => {
      this.trackListener(event, listener, false);
      return originalAddListener(event, listener);
    };

    this.once = (event: string, listener: Function) => {
      this.trackListener(event, listener, true);
      return originalOnce(event, listener);
    };

    this.removeListener = (event: string, listener: Function) => {
      this.untrackListener(event, listener);
      return originalRemoveListener(event, listener);
    };

    this.off = (event: string, listener: Function) => {
      this.untrackListener(event, listener);
      return originalOff(event, listener);
    };

    this.removeAllListeners = (event?: string) => {
      if (event) {
        this.eventListeners.delete(event);
      } else {
        this.eventListeners.clear();
      }
      return originalRemoveAllListeners(event);
    };
  }

  /**
   * Tracks an event listener for cleanup
   */
  private trackListener(event: string, listener: Function, once: boolean): void {
    if (!this.eventListeners.has(event)) {
      this.eventListeners.set(event, new Set());
    }
    this.eventListeners.get(event)!.add({ event, listener, once });
  }

  /**
   * Untracks an event listener
   */
  private untrackListener(event: string, listener: Function): void {
    const listeners = this.eventListeners.get(event);
    if (listeners) {
      for (const listenerInfo of Array.from(listeners)) {
        if (listenerInfo.listener === listener) {
          listeners.delete(listenerInfo);
          break;
        }
      }
      if (listeners.size === 0) {
        this.eventListeners.delete(event);
      }
    }
  }

  /**
   * Removes all tracked event listeners
   */
  private removeAllEventListeners(): void {
    // Call the original removeAllListeners for each event
    for (const event of Array.from(this.eventListeners.keys())) {
      super.removeAllListeners(event);
    }
    this.eventListeners.clear();
  }

  /**
   * Gets total listener count
   */
  private getTotalListenerCount(): number {
    let total = 0;
    for (const listeners of Array.from(this.eventListeners.values())) {
      total += listeners.size;
    }
    return total;
  }

  /**
   * Starts memory monitoring using TimerManager
   */
  private startMemoryMonitoring(): void {
    this.memoryCheckTimer = this.timerManager.setInterval(
      () => {
        this.checkMemoryUsage();
      },
      WS_MEMORY_CONSTANTS.MEMORY_CHECK_INTERVAL,
      this.componentId,
      'memory-check'
    );
  }

  /**
   * Checks memory usage and performs cleanup if needed
   */
  private checkMemoryUsage(): void {
    const memUsage = process.memoryUsage();
    this.memoryStats.memoryUsage = memUsage;
    this.memoryStats.lastMemoryCheck = new Date();

    // Check for memory pressure
    if (memUsage.heapUsed > WS_MEMORY_CONSTANTS.MEMORY_PRESSURE_THRESHOLD) {
      this.logger.warn('Memory pressure detected, triggering cleanup', {
        context: {
          heapUsed: Math.round(memUsage.heapUsed / 1024 / 1024) + 'MB',
          heapTotal: Math.round(memUsage.heapTotal / 1024 / 1024) + 'MB',
          queueSize: this.messageQueue.length,
          listenerCount: this.getTotalListenerCount(),
        },
      });

      this.forceCleanup();
    }

    // Check queue size
    if (this.messageQueue.length > WS_MEMORY_CONSTANTS.MAX_MESSAGE_QUEUE_SIZE) {
      this.logger.warn('Message queue size exceeded limit, trimming', {
        context: {
          currentSize: this.messageQueue.length,
          maxSize: WS_MEMORY_CONSTANTS.MAX_MESSAGE_QUEUE_SIZE,
        },
      });

      this.trimMessageQueue();
    }

    // Update max queue size
    this.memoryStats.queueSize = this.messageQueue.length;
    if (this.messageQueue.length > this.memoryStats.maxQueueSize) {
      this.memoryStats.maxQueueSize = this.messageQueue.length;
    }
  }

  /**
   * Queues a message with proper size limits
   */
  private queueMessage(message: WebSocketMessage): void {
    if (this.isDestroyed) {
      return;
    }

    // Check if we're at the queue size limit
    if (this.messageQueue.length >= WS_MEMORY_CONSTANTS.MAX_MESSAGE_QUEUE_SIZE) {
      // Remove oldest messages (FIFO)
      const toRemove = Math.min(
        WS_MEMORY_CONSTANTS.CLEANUP_BATCH_SIZE,
        this.messageQueue.length - WS_MEMORY_CONSTANTS.MAX_MESSAGE_QUEUE_SIZE + 1
      );

      const removed = this.messageQueue.splice(0, toRemove);
      this.memoryStats.droppedMessages += removed.length;

      this.logger.warn(`Dropped ${removed.length} old messages from queue due to size limit`, {
        context: {
          droppedCount: removed.length,
          queueSize: this.messageQueue.length,
          maxSize: WS_MEMORY_CONSTANTS.MAX_MESSAGE_QUEUE_SIZE,
        },
      });
    }

    const queuedMessage: QueuedMessage = {
      ...message,
      id: this.generateMessageId(),
      createdAt: Date.now(),
      retryCount: 0,
    };

    this.messageQueue.push(queuedMessage);

    this.logger.debug('Message queued', {
      context: {
        messageId: queuedMessage.id,
        type: message.type,
        channel: message.channel,
        queueSize: this.messageQueue.length,
      },
    });
  }

  /**
   * Trims the message queue to prevent memory leaks
   */
  private trimMessageQueue(): void {
    const targetSize = Math.floor(WS_MEMORY_CONSTANTS.MAX_MESSAGE_QUEUE_SIZE * 0.8);
    if (this.messageQueue.length > targetSize) {
      const toRemove = this.messageQueue.length - targetSize;
      const removed = this.messageQueue.splice(0, toRemove);
      this.memoryStats.droppedMessages += removed.length;

      this.logger.debug(`Trimmed ${removed.length} messages from queue`, {
        context: {
          removedCount: removed.length,
          queueSize: this.messageQueue.length,
          targetSize,
        },
      });
    }
  }

  /**
   * Cleans up expired messages from the queue
   */
  private cleanupMessageQueue(): void {
    const now = Date.now();
    const maxAge = 5 * 60 * 1000; // 5 minutes

    const initialSize = this.messageQueue.length;
    this.messageQueue = this.messageQueue.filter(msg => {
      return (now - msg.createdAt) < maxAge;
    });

    const removedCount = initialSize - this.messageQueue.length;
    if (removedCount > 0) {
      this.memoryStats.droppedMessages += removedCount;
      this.logger.debug(`Cleaned up ${removedCount} expired messages from queue`, {
        context: {
          removedCount,
          queueSize: this.messageQueue.length,
        },
      });
    }
  }

  /**
   * Cleans up event listeners for destroyed events
   */
  private cleanupEventListeners(): void {
    // Remove any listeners for events that might cause memory leaks
    const cleanupEvents = ['error', 'close', 'end', 'drain'];

    for (const event of cleanupEvents) {
      const listeners = this.eventListeners.get(event);
      if (listeners && listeners.size > 10) { // Arbitrary threshold
        this.logger.warn(`Large number of listeners detected for event '${event}', cleaning up`, {
          context: { listenerCount: listeners.size },
        });

        // Keep only the most recent listeners
        const listenerArray = Array.from(listeners);
        const toKeep = listenerArray.slice(-5); // Keep last 5

        this.eventListeners.set(event, new Set(toKeep));
      }
    }
  }

  /**
   * Generates a unique message ID
   */
  private generateMessageId(): string {
    return `msg_${Date.now()}_${++this.messageIdCounter}_${Math.random().toString(36).substr(2, 9)}`;
  }
}

// =============================================================================
// Global WebSocket Client Instance
// =============================================================================

let _wsClient: PolymarketWebSocketClient | null = null;
let _isShuttingDown = false;

/**
 * Gets the global Polymarket WebSocket client instance
 */
export function getPolymarketWebSocketClient(config?: Partial<WebSocketConfig>): PolymarketWebSocketClient {
  if (_isShuttingDown) {
    throw new IngestionError('WebSocket client is shutting down', 'WEBSOCKET_SHUTTING_DOWN');
  }

  if (_wsClient === null) {
    _wsClient = new PolymarketWebSocketClient(config);

    // Set up cleanup on process exit
    setupGlobalCleanup();
  }
  return _wsClient;
}

/**
 * Creates a new Polymarket WebSocket client instance
 */
export function createPolymarketWebSocketClient(config?: Partial<WebSocketConfig>): PolymarketWebSocketClient {
  if (_isShuttingDown) {
    throw new IngestionError('WebSocket client is shutting down', 'WEBSOCKET_SHUTTING_DOWN');
  }

  return new PolymarketWebSocketClient(config);
}

/**
 * Destroys the global WebSocket client instance
 */
export async function destroyGlobalPolymarketWebSocketClient(): Promise<void> {
  _isShuttingDown = true;

  if (_wsClient) {
    try {
      await _wsClient.destroy();
      _wsClient = null;
    } catch (error) {
      console.error('Error destroying global WebSocket client:', error);
    }
  }
}

/**
 * Gets the global WebSocket client instance without creating one
 */
export function getGlobalPolymarketWebSocketClient(): PolymarketWebSocketClient | null {
  return _wsClient;
}

/**
 * Checks if the global WebSocket client exists and is connected
 */
export function isGlobalWebSocketClientConnected(): boolean {
  return _wsClient?.isConnected() ?? false;
}

/**
 * Sets up global cleanup handlers
 */
function setupGlobalCleanup(): void {
  // Only set up handlers once
  if (process.listeners('exit').length > 0 &&
      process.listeners('exit').some(listener => listener.toString().includes('destroyGlobalPolymarketWebSocketClient'))) {
    return;
  }

  const cleanup = async () => {
    try {
      await destroyGlobalPolymarketWebSocketClient();
    } catch (error) {
      console.error('Error during WebSocket cleanup:', error);
    }
  };

  // Handle various exit scenarios
  process.on('exit', cleanup);
  process.on('SIGINT', cleanup);
  process.on('SIGTERM', cleanup);
  process.on('SIGUSR2', cleanup); // nodemon restart
  process.on('uncaughtException', cleanup);
  process.on('unhandledRejection', cleanup);
}

// =============================================================================
// Export
// =============================================================================

export default {
  PolymarketWebSocketClient,
  getPolymarketWebSocketClient,
  createPolymarketWebSocketClient,
  destroyGlobalPolymarketWebSocketClient,
  getGlobalPolymarketWebSocketClient,
  isGlobalWebSocketClientConnected,
  WS_MEMORY_CONSTANTS,
};
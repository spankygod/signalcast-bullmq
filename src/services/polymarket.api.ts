/**
 * Polymarket REST API client
 * Provides comprehensive API integration with rate limiting, caching, and error handling
 */

import axios, { AxiosInstance, AxiosResponse, AxiosError } from 'axios';
import { createApiConfig, getEnv } from '../config/env';
import { logger, createComponentLogger } from '../utils/logger';
import { retry, CircuitBreaker, defaultRetryCondition } from '../utils/retry';
import {
  PolymarketEvent,
  PolymarketMarket,
  PolymarketApiResponse,
  PolymarketPrice,
  ApiConfig,
  ApiError,
  IngestionError,
  PaginationParams,
  FilterParams
} from '../types';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface PolymarketApiOptions {
  timeout?: number;
  retries?: number;
  retryDelay?: number;
  enableCache?: boolean;
  cacheTimeout?: number;
  enableRateLimit?: boolean;
}

export interface EventsQueryParams {
  limit?: number;
  offset?: number;
  active?: boolean;
  closed?: boolean;
  featured?: boolean;
  category?: string;
  tags?: string[];
  sortBy?: 'volume' | 'liquidity' | 'created' | 'closing';
  sortOrder?: 'asc' | 'desc';
}

export interface MarketsQueryParams {
  limit?: number;
  offset?: number;
  eventId?: string;
  active?: boolean;
  closed?: boolean;
  featured?: boolean;
  conditionId?: string;
  marketType?: string;
  sortBy?: 'volume' | 'liquidity' | 'price' | 'created';
  sortOrder?: 'asc' | 'desc';
}

export interface PriceQueryParams {
  tokenIds: string[];
  from?: Date;
  to?: Date;
  granularity?: '1m' | '5m' | '15m' | '1h' | '4h' | '1d';
}

export interface GammaEvent {
  id: string;
  title: string;
  description?: string;
  url?: string;
  image?: string;
  icon?: string;
  category?: string;
  subcategory?: string;
  sport?: string;
  start_date?: string;
  end_date?: string;
  creation_date?: string;
  published_at?: string;
  created_at?: string;
  updated_at?: string;
  closed_time?: string;
  resolve_time?: string;
  tags: string[];
  active: boolean;
  closed: boolean;
  archived: boolean;
  restricted: boolean;
  new: boolean;
  featured: boolean;
  comments_enabled: boolean;
  cyom: boolean;
  show_all_outcomes: boolean;
  show_market_images: boolean;
  enable_neg_risk: boolean;
  neg_risk_augmented: boolean;
  pending_deployment: boolean;
  deploying: boolean;
  resolves_relatively: boolean;
  is_pending_report: boolean;
  voided: boolean;
  fpp_selected: boolean;
  archived_unverified: boolean;
  needs_rollback: boolean;
  in_phase_2: boolean;
  enable_sabo_bet: boolean;
  has_automation: boolean;
  automation_run_once: boolean;
  manual_resolution: boolean;
  liquidity?: number;
  volume_total?: number;
  open_interest?: number;
  competitive?: number;
  volume_24h?: number;
  volume_1wk?: number;
  volume_1mo?: number;
  volume_1yr?: number;
  liquidity_amm?: number;
  liquidity_clob?: number;
  volume_24h_amm?: number;
  volume_24h_clob?: number;
  comment_count?: number;
  question_id?: string;
  sort_by?: string;
}

export interface GammaMarket {
  id: string;
  question: string;
  description?: string;
  slug: string;
  condition_id: string;
  market_type?: string;
  category?: string;
  subcategory?: string;
  sport?: string;
  start_date?: string;
  end_date?: string;
  closed_time?: string;
  created_at?: string;
  updated_at?: string;
  outcome_titles: string[];
  outcome_prices: number[];
  clob_token_ids: string[];
  uma_resolution_statuses: string[];
  image?: string;
  icon?: string;
  twitter_card_location?: string;
  twitter_card_last_refreshed?: string;
  twitter_card_last_validated?: string;
  market_maker_address?: string;
  updated_by?: string;
  submitted_by?: string;
  question_id?: string;
  active: boolean;
  closed: boolean;
  archived: boolean;
  restricted: boolean;
  featured: boolean;
  new: boolean;
  sent_discord: boolean;
  enable_orderbook: boolean;
  wide_format: boolean;
  clear_book_on_start: boolean;
  manual_activation: boolean;
  neg_risk_other: boolean;
  fpmm_live: boolean;
  ready: boolean;
  funded: boolean;
  cyom: boolean;
  approved: boolean;
  pagerduty_notification_enabled: boolean;
  ready_for_cron: boolean;
  holding_rewards_enabled: boolean;
  rfq_enabled: boolean;
  fees_enabled: boolean;
  enable_making: boolean;
  enable_sabo_bet: boolean;
  custom_outcomes: boolean;
  is_sabo: boolean;
  is_neg_risk: boolean;
  is_scalar: boolean;
  is_dynamic: boolean;
  is_permissions_protected: boolean;
  is_automated: boolean;
  requires_whitelist: boolean;
  liquidity?: number;
  fee?: number;
  volume_total?: number;
  volume_24h?: number;
  volume_num?: number;
  liquidity_num?: number;
  competitive?: number;
  group_item_threshold?: number;
  rewards_min_size?: number;
  rewards_max_spread?: number;
  spread?: number;
  one_day_price_change?: number;
  one_hour_price_change?: number;
  one_week_price_change?: number;
  one_month_price_change?: number;
  one_year_price_change?: number;
  last_trade_price?: number;
  best_bid?: number;
  best_ask?: number;
  min_price?: number;
  max_price?: number;
  tick_size?: number;
  volume_1wk?: number;
  volume_1mo?: number;
  volume_1yr?: number;
  volume_1wk_amm?: number;
  volume_1mo_amm?: number;
  volume_1yr_amm?: number;
  volume_1wk_clob?: number;
  volume_1mo_clob?: number;
  volume_1yr_clob?: number;
  volume_24h_amm?: number;
  volume_24h_clob?: number;
  share_volume?: number;
  open_interest?: number;
  total_trades?: number;
  unique_traders?: number;
  funding_rate?: number;
  settlement_fee_rate?: number;
  group_item_title?: string;
  uma_resolution_status?: string;
  creator?: string;
  resolution_title?: string;
  winner?: string;
  is_resolved?: boolean;
  resolve_time?: string;
  resolved_by?: string;
}

export interface GammaPrice {
  token_id: string;
  price: number;
  timestamp: string;
  change_24h?: number;
  volume_24h?: number;
  liquidity?: number;
}

export interface ApiRateLimitInfo {
  requestsRemaining: number;
  requestsTotal: number;
  resetTime: number;
  retryAfter?: number;
}

export interface CacheEntry<T> {
  data: T;
  timestamp: number;
  expiresAt: number;
}

// =============================================================================
// Rate Limiter Implementation
// =============================================================================

class RateLimiter {
  private requests: number[] = [];
  private readonly maxRequests: number;
  private readonly windowMs: number;
  private readonly logger = createComponentLogger('rate-limiter');

  constructor(requestsPerSecond: number, burstSize: number) {
    this.maxRequests = burstSize;
    this.windowMs = 1000; // 1 second window
  }

  async acquire(): Promise<void> {
    const now = Date.now();

    // Clean old requests outside the window
    this.requests = this.requests.filter(time => now - time < this.windowMs);

    if (this.requests.length >= this.maxRequests) {
      const oldestRequest = Math.min(...this.requests);
      const waitTime = this.windowMs - (now - oldestRequest);

      this.logger.debug(`Rate limit reached, waiting ${waitTime}ms`, {
        context: {
          currentRequests: this.requests.length,
          maxRequests: this.maxRequests,
          waitTime,
        },
      });

      await new Promise(resolve => setTimeout(resolve, waitTime));
    }

    this.requests.push(now);
  }

  getInfo(): ApiRateLimitInfo {
    const now = Date.now();
    const recentRequests = this.requests.filter(time => now - time < this.windowMs);

    return {
      requestsRemaining: Math.max(0, this.maxRequests - recentRequests.length),
      requestsTotal: this.maxRequests,
      resetTime: Math.min(...this.requests) + this.windowMs,
    };
  }
}

// =============================================================================
// Cache Implementation
// =============================================================================>

class ApiCache {
  private cache = new Map<string, CacheEntry<any>>();
  private readonly defaultTimeout: number;
  private readonly logger = createComponentLogger('api-cache');

  constructor(defaultTimeoutMs: number = 5 * 60 * 1000) { // 5 minutes default
    this.defaultTimeout = defaultTimeoutMs;
  }

  set<T>(key: string, data: T, timeoutMs?: number): void {
    const now = Date.now();
    const timeout = timeoutMs || this.defaultTimeout;

    const entry: CacheEntry<T> = {
      data,
      timestamp: now,
      expiresAt: now + timeout,
    };

    this.cache.set(key, entry);

    this.logger.debug('Cache entry added', {
      context: {
        key: key.substring(0, 50), // Log truncated key
        timeout,
        cacheSize: this.cache.size,
      },
    });
  }

  get<T>(key: string): T | null {
    const entry = this.cache.get(key);

    if (!entry) {
      return null;
    }

    const now = Date.now();

    if (now > entry.expiresAt) {
      this.cache.delete(key);
      this.logger.debug('Cache entry expired', {
        context: {
          key: key.substring(0, 50),
          age: now - entry.timestamp,
        },
      });
      return null;
    }

    this.logger.debug('Cache entry hit', {
      context: {
        key: key.substring(0, 50),
        age: now - entry.timestamp,
        ttl: entry.expiresAt - now,
      },
    });

    return entry.data as T;
  }

  clear(): void {
    const size = this.cache.size;
    this.cache.clear();
    this.logger.info('Cache cleared', {
      context: { clearedEntries: size },
    });
  }

  cleanup(): void {
    const now = Date.now();
    let cleaned = 0;

    for (const [key, entry] of this.cache.entries()) {
      if (now > entry.expiresAt) {
        this.cache.delete(key);
        cleaned++;
      }
    }

    if (cleaned > 0) {
      this.logger.debug('Cache cleanup completed', {
        context: {
          cleaned,
          remaining: this.cache.size,
        },
      });
    }
  }

  getStats(): { size: number; entries: number } {
    return {
      size: this.cache.size,
      entries: this.cache.size,
    };
  }
}

// =============================================================================
// Polymarket API Client
// =============================================================================

export class PolymarketApiClient {
  private client: AxiosInstance;
  private context7Client: AxiosInstance;
  private config: ApiConfig;
  private rateLimiter: RateLimiter;
  private cache: ApiCache;
  private circuitBreaker: CircuitBreaker;
  private logger = createComponentLogger('polymarket-api');

  constructor(options: PolymarketApiOptions = {}) {
    this.config = createApiConfig().polymarket;

    // Create main axios instance for Gamma API
    this.client = axios.create({
      baseURL: this.config.baseUrl,
      timeout: options.timeout || this.config.timeout,
      headers: {
        'Content-Type': 'application/json',
        'User-Agent': 'signalcast-ingestion/1.0.0',
        'Accept': 'application/json',
      },
    });

    // Create Context7 axios instance for additional market data
    this.context7Client = axios.create({
      baseURL: this.config.context7Url,
      timeout: options.timeout || this.config.timeout,
      headers: {
        'Content-Type': 'application/json',
        'User-Agent': 'signalcast-ingestion/1.0.0',
        'Accept': 'application/json',
      },
    });

    // Set up request/response interceptors for both clients
    this.setupInterceptors();
    this.setupContext7Interceptors();

    // Initialize rate limiter
    this.rateLimiter = new RateLimiter(
      this.config.rateLimit.requestsPerSecond,
      this.config.rateLimit.burstSize
    );

    // Initialize cache
    this.cache = new ApiCache(options.cacheTimeout || 5 * 60 * 1000); // 5 minutes

    // Initialize circuit breaker
    this.circuitBreaker = new CircuitBreaker({
      failureThreshold: 5,
      resetTimeout: 60000, // 1 minute
      name: 'polymarket-api-circuit-breaker',
      onStateChange: (oldState, newState) => {
        this.logger.info('API circuit breaker state changed', {
          context: { oldState, newState },
        });
      },
    });

    // Start cache cleanup interval
    setInterval(() => this.cache.cleanup(), 60 * 1000); // Every minute

    this.logger.info('Polymarket API client initialized', {
      context: {
        baseUrl: this.config.baseUrl,
        timeout: this.client.defaults.timeout,
        rateLimit: this.config.rateLimit,
      },
    });
  }

  /**
   * Fetches events from Gamma API
   */
  async getEvents(params: EventsQueryParams = {}): Promise<PolymarketApiResponse<GammaEvent[]>> {
    const operation = 'get-events';
    const cacheKey = `events:${JSON.stringify(params)}`;

    try {
      return await this.circuitBreaker.execute(async () => {
        // Check cache first
        if (params.limit && params.limit < 100) { // Only cache small requests
          const cached = this.cache.get<PolymarketApiResponse<GammaEvent[]>>(cacheKey);
          if (cached) {
            return cached;
          }
        }

        // Apply rate limiting
        await this.rateLimiter.acquire();

        // Build query parameters
        const queryParams = new URLSearchParams();

        if (params.limit) queryParams.append('limit', params.limit.toString());
        if (params.offset) queryParams.append('offset', params.offset.toString());
        if (params.active !== undefined) queryParams.append('active', params.active.toString());
        if (params.closed !== undefined) queryParams.append('closed', params.closed.toString());
        if (params.featured !== undefined) queryParams.append('featured', params.featured.toString());
        if (params.category) queryParams.append('category', params.category);
        if (params.tags) queryParams.append('tags', params.tags.join(','));
        if (params.sortBy) queryParams.append('sortBy', params.sortBy);
        if (params.sortOrder) queryParams.append('sortOrder', params.sortOrder);

        const url = queryParams.toString() ? `/events?${queryParams.toString()}` : '/events';

        this.logger.debug(`Fetching events from Gamma API`, {
          context: {
            url: `${this.config.baseUrl}${url}`,
            params,
            operation,
          },
        });

        const response = await retry(
          async () => {
            const result = await this.client.get(url);
            return result;
          },
          {
            maxAttempts: this.config.retries,
            baseDelay: this.config.retryDelay,
            retryCondition: defaultRetryCondition,
            name: `${operation}-request`,
          }
        );

        const result: PolymarketApiResponse<GammaEvent[]> = {
          success: true,
          data: response.data,
        };

        // Cache successful small requests
        if (params.limit && params.limit < 100 && result.data) {
          this.cache.set(cacheKey, result, 2 * 60 * 1000); // 2 minutes for events
        }

        this.logger.info(`Successfully fetched ${result.data?.length || 0} events`, {
          context: {
            count: result.data?.length || 0,
            operation,
            params,
          },
        });

        return result;

      });

    } catch (error) {
      return this.handleApiError(error, operation);
    }
  }

  /**
   * Fetches a single event by ID from Gamma API
   */
  async getEvent(eventId: string): Promise<PolymarketApiResponse<GammaEvent>> {
    const operation = 'get-event';
    const cacheKey = `event:${eventId}`;

    try {
      return await this.circuitBreaker.execute(async () => {
        // Check cache first
        const cached = this.cache.get<PolymarketApiResponse<GammaEvent>>(cacheKey);
        if (cached) {
          return cached;
        }

        // Apply rate limiting
        await this.rateLimiter.acquire();

        this.logger.debug(`Fetching event from Gamma API`, {
          context: {
            eventId,
            operation,
          },
        });

        const response = await retry(
          async () => {
            const result = await this.client.get(`/events/${eventId}`);
            return result;
          },
          {
            maxAttempts: this.config.retries,
            baseDelay: this.config.retryDelay,
            retryCondition: defaultRetryCondition,
            name: `${operation}-request`,
          }
        );

        const result: PolymarketApiResponse<GammaEvent> = {
          success: true,
          data: response.data,
        };

        // Cache successful request
        this.cache.set(cacheKey, result, 60 * 1000); // 1 minute for individual events

        this.logger.info(`Successfully fetched event`, {
          context: {
            eventId,
            operation,
          },
        });

        return result;

      });

    } catch (error) {
      return this.handleApiError(error, operation);
    }
  }

  /**
   * Fetches markets from Gamma API
   */
  async getMarkets(params: MarketsQueryParams = {}): Promise<PolymarketApiResponse<GammaMarket[]>> {
    const operation = 'get-markets';
    const cacheKey = `markets:${JSON.stringify(params)}`;

    try {
      return await this.circuitBreaker.execute(async () => {
        // Check cache first for small requests
        if (params.limit && params.limit < 100) {
          const cached = this.cache.get<PolymarketApiResponse<GammaMarket[]>>(cacheKey);
          if (cached) {
            return cached;
          }
        }

        // Apply rate limiting
        await this.rateLimiter.acquire();

        // Build query parameters
        const queryParams = new URLSearchParams();

        if (params.limit) queryParams.append('limit', params.limit.toString());
        if (params.offset) queryParams.append('offset', params.offset.toString());
        if (params.eventId) queryParams.append('eventId', params.eventId);
        if (params.active !== undefined) queryParams.append('active', params.active.toString());
        if (params.closed !== undefined) queryParams.append('closed', params.closed.toString());
        if (params.featured !== undefined) queryParams.append('featured', params.featured.toString());
        if (params.conditionId) queryParams.append('conditionId', params.conditionId);
        if (params.marketType) queryParams.append('marketType', params.marketType);
        if (params.sortBy) queryParams.append('sortBy', params.sortBy);
        if (params.sortOrder) queryParams.append('sortOrder', params.sortOrder);

        const url = queryParams.toString() ? `/markets?${queryParams.toString()}` : '/markets';

        this.logger.debug(`Fetching markets from Gamma API`, {
          context: {
            url: `${this.config.baseUrl}${url}`,
            params,
            operation,
          },
        });

        const response = await retry(
          async () => {
            const result = await this.client.get(url);
            return result;
          },
          {
            maxAttempts: this.config.retries,
            baseDelay: this.config.retryDelay,
            retryCondition: defaultRetryCondition,
            name: `${operation}-request`,
          }
        );

        const result: PolymarketApiResponse<GammaMarket[]> = {
          success: true,
          data: response.data,
        };

        // Cache successful small requests
        if (params.limit && params.limit < 100 && result.data) {
          this.cache.set(cacheKey, result, 60 * 1000); // 1 minute for markets
        }

        this.logger.info(`Successfully fetched ${result.data?.length || 0} markets`, {
          context: {
            count: result.data?.length || 0,
            operation,
            params,
          },
        });

        return result;

      });

    } catch (error) {
      return this.handleApiError(error, operation);
    }
  }

  /**
   * Fetches price data for tokens from Gamma API
   */
  async getPrices(params: PriceQueryParams): Promise<PolymarketApiResponse<GammaPrice[]>> {
    const operation = 'get-prices';
    const cacheKey = `prices:${JSON.stringify(params)}`;

    try {
      return await this.circuitBreaker.execute(async () => {
        // Check cache first (price data can be cached longer)
        const cached = this.cache.get<PolymarketApiResponse<GammaPrice[]>>(cacheKey);
        if (cached) {
          return cached;
        }

        // Apply rate limiting
        await this.rateLimiter.acquire();

        // Build query parameters
        const queryParams = new URLSearchParams();

        queryParams.append('tokenIds', params.tokenIds.join(','));
        if (params.from) queryParams.append('from', params.from.toISOString());
        if (params.to) queryParams.append('to', params.to.toISOString());
        if (params.granularity) queryParams.append('granularity', params.granularity);

        const url = `/prices?${queryParams.toString()}`;

        this.logger.debug(`Fetching prices from Gamma API`, {
          context: {
            url: `${this.config.baseUrl}${url}`,
            params,
            operation,
          },
        });

        const response = await retry(
          async () => {
            const result = await this.client.get(url);
            return result;
          },
          {
            maxAttempts: this.config.retries,
            baseDelay: this.config.retryDelay,
            retryCondition: defaultRetryCondition,
            name: `${operation}-request`,
          }
        );

        const result: PolymarketApiResponse<GammaPrice[]> = {
          success: true,
          data: response.data,
        };

        // Cache price data for longer periods
        const cacheTimeout = params.granularity === '1d' ? 5 * 60 * 1000 : // 5 minutes for daily
                           params.granularity === '1h' ? 2 * 60 * 1000 : // 2 minutes for hourly
                           30 * 1000; // 30 seconds for intraday

        this.cache.set(cacheKey, result, cacheTimeout);

        this.logger.info(`Successfully fetched ${result.data?.length || 0} price points`, {
          context: {
            count: result.data?.length || 0,
            operation,
            params,
          },
        });

        return result;

      });

    } catch (error) {
      return this.handleApiError(error, operation);
    }
  }

  /**
   * Gets API rate limit information
   */
  getRateLimitInfo(): ApiRateLimitInfo {
    return this.rateLimiter.getInfo();
  }

  /**
   * Gets cache statistics
   */
  getCacheStats(): { size: number; entries: number } {
    return this.cache.getStats();
  }

  /**
   * Clears the API cache
   */
  clearCache(): void {
    this.cache.clear();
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
    this.logger.info(`Circuit breaker forced to ${state} state`);
  }

  /**
   * Tests API connectivity
   */
  async testConnection(): Promise<boolean> {
    try {
      // Test Gamma API
      const gammaResponse = await this.getEvents({ limit: 1 });
      if (!gammaResponse.success) {
        this.logger.error('Gamma API connection test failed', gammaResponse.error as string);
        return false;
      }

      // Test Context7 API with a simple request
      const context7Response = await this.context7Client.get('/health');
      if (context7Response.status !== 200) {
        this.logger.error('Context7 API connection test failed');
        return false;
      }

      this.logger.info('Both Gamma and Context7 APIs are reachable');
      return true;
    } catch (error) {
      this.logger.error('API connection test failed', error instanceof Error ? error : new Error(String(error)));
      return false;
    }
  }

  /**
   * Fetches additional market data from Context7 API
   */
  async getMarketDataFromContext7(marketId: string): Promise<PolymarketApiResponse<any>> {
    const operation = 'get-market-context7';
    const cacheKey = `market-context7:${marketId}`;

    try {
      return await this.circuitBreaker.execute(async () => {
        // Check cache first
        const cached = this.cache.get<PolymarketApiResponse<any>>(cacheKey);
        if (cached) {
          return cached;
        }

        // Apply rate limiting
        await this.rateLimiter.acquire();

        const url = `/markets/${marketId}/context`;

        this.logger.debug(`Fetching market data from Context7`, {
          context: {
            marketId,
            url: `${this.config.polymarket.context7Url}${url}`,
            operation,
          },
        });

        const response = await retry(
          async () => {
            const result = await this.context7Client.get(url);
            return result;
          },
          {
            maxAttempts: this.config.polymarket.retries,
            baseDelay: this.config.polymarket.retryDelay,
            retryCondition: defaultRetryCondition,
            name: `${operation}-request`,
          }
        );

        const result: PolymarketApiResponse<any> = {
          success: true,
          data: response.data,
        };

        // Cache Context7 data for 5 minutes
        this.cache.set(cacheKey, result, 5 * 60 * 1000);

        this.logger.info(`Successfully fetched market data from Context7`, {
          context: {
            marketId,
            operation,
          },
        });

        return result;
      });
    } catch (error) {
      return this.handleApiError(error, operation);
    }
  }

  /**
   * Fetches token metadata from Context7 API
   */
  async getTokenMetadata(tokenId: string): Promise<PolymarketApiResponse<any>> {
    const operation = 'get-token-metadata';
    const cacheKey = `token-metadata:${tokenId}`;

    try {
      return await this.circuitBreaker.execute(async () => {
        // Check cache first
        const cached = this.cache.get<PolymarketApiResponse<any>>(cacheKey);
        if (cached) {
          return cached;
        }

        // Apply rate limiting
        await this.rateLimiter.acquire();

        const url = `/tokens/${tokenId}/metadata`;

        this.logger.debug(`Fetching token metadata from Context7`, {
          context: {
            tokenId,
            url: `${this.config.polymarket.context7Url}${url}`,
            operation,
          },
        });

        const response = await retry(
          async () => {
            const result = await this.context7Client.get(url);
            return result;
          },
          {
            maxAttempts: this.config.polymarket.retries,
            baseDelay: this.config.polymarket.retryDelay,
            retryCondition: defaultRetryCondition,
            name: `${operation}-request`,
          }
        );

        const result: PolymarketApiResponse<any> = {
          success: true,
          data: response.data,
        };

        // Cache token metadata for 10 minutes
        this.cache.set(cacheKey, result, 10 * 60 * 1000);

        this.logger.info(`Successfully fetched token metadata from Context7`, {
          context: {
            tokenId,
            operation,
          },
        });

        return result;
      });
    } catch (error) {
      return this.handleApiError(error, operation);
    }
  }

  /**
   * Sets up axios interceptors for logging and error handling
   */
  private setupInterceptors(): void {
    // Request interceptor
    this.client.interceptors.request.use(
      (config) => {
        this.logger.debug(`API Request: ${config.method?.toUpperCase()} ${config.url}`, {
          context: {
            method: config.method?.toUpperCase(),
            url: config.url,
            headers: config.headers,
            params: config.params,
          },
        });

        return config;
      },
      (error) => {
        this.logger.error('API Request Error', error);
        return Promise.reject(error);
      }
    );

    // Response interceptor
    this.client.interceptors.response.use(
      (response) => {
        this.logger.debug(`API Response: ${response.status} ${response.config.url}`, {
          context: {
            status: response.status,
            url: response.config.url,
            responseSize: JSON.stringify(response.data).length,
            duration: response.headers['x-response-time'],
          },
        });

        return response;
      },
      (error) => {
        if (error.response) {
          this.logger.error(`API Response Error: ${error.response.status} ${error.config?.url}`, {
            context: {
              status: error.response.status,
              url: error.config?.url,
              data: error.response.data,
              headers: error.response.headers,
            },
          });
        } else if (error.request) {
          this.logger.error('API Network Error', {
            context: {
              url: error.config?.url,
              message: error.message,
              code: error.code,
            },
          });
        } else {
          this.logger.error('API Request Setup Error', error);
        }

        return Promise.reject(error);
      }
    );
  }

  /**
   * Sets up Context7 axios interceptors for logging and error handling
   */
  private setupContext7Interceptors(): void {
    // Request interceptor
    this.context7Client.interceptors.request.use(
      (config) => {
        this.logger.debug(`Context7 Request: ${config.method?.toUpperCase()} ${config.url}`, {
          context: {
            method: config.method?.toUpperCase(),
            url: config.url,
            headers: config.headers,
            params: config.params,
          },
        });

        return config;
      },
      (error) => {
        this.logger.error('Context7 Request Error', error);
        return Promise.reject(error);
      }
    );

    // Response interceptor
    this.context7Client.interceptors.response.use(
      (response) => {
        this.logger.debug(`Context7 Response: ${response.status} ${response.config.url}`, {
          context: {
            status: response.status,
            url: response.config.url,
            responseSize: JSON.stringify(response.data).length,
            duration: response.headers['x-response-time'],
          },
        });

        return response;
      },
      (error) => {
        if (error.response) {
          this.logger.error(`Context7 Response Error: ${error.response.status} ${error.config?.url}`, {
            context: {
              status: error.response.status,
              url: error.config?.url,
              data: error.response.data,
              headers: error.response.headers,
            },
          });
        } else if (error.request) {
          this.logger.error('Context7 Network Error', {
            context: {
              url: error.config?.url,
              message: error.message,
              code: error.code,
            },
          });
        } else {
          this.logger.error('Context7 Request Setup Error', error);
        }

        return Promise.reject(error);
      }
    );
  }

  /**
   * Handles API errors and converts them to consistent response format
   */
  private handleApiError(error: any, operation: string): PolymarketApiResponse<any> {
    this.logger.error(`API operation failed: ${operation}`, error instanceof Error ? error : new Error(String(error)), {
      context: {
        operation,
        errorType: error.constructor.name,
      },
    });

    if (error.response) {
      // API responded with error status
      return {
        success: false,
        error: `HTTP ${error.response.status}: ${error.response.statusText}`,
        message: error.response.data?.message || error.message,
      };
    } else if (error.request) {
      // Network error
      return {
        success: false,
        error: 'Network Error',
        message: 'Unable to connect to Polymarket API',
      };
    } else {
      // Request setup error
      return {
        success: false,
        error: 'Request Error',
        message: error.message || 'Unknown error occurred',
      };
    }
  }
}

// =============================================================================
// Global API Client Instance
// =============================================================================

let _apiClient: PolymarketApiClient | null = null;

/**
 * Gets the global Polymarket API client instance
 */
export function getPolymarketApiClient(options?: PolymarketApiOptions): PolymarketApiClient {
  if (_apiClient === null) {
    _apiClient = new PolymarketApiClient(options);
  }
  return _apiClient;
}

/**
 * Creates a new Polymarket API client instance
 */
export function createPolymarketApiClient(options?: PolymarketApiOptions): PolymarketApiClient {
  return new PolymarketApiClient(options);
}

// =============================================================================
// Export
// =============================================================================

export default {
  PolymarketApiClient,
  getPolymarketApiClient,
  createPolymarketApiClient,
  RateLimiter,
  ApiCache,
};
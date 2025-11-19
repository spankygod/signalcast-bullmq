/**
 * Core TypeScript types for the prediction market ingestion system
 * Includes database models, Polymarket API responses, and utility types
 */

// =============================================================================
// Database Models (based on db_schema.sql)
// =============================================================================

export interface UUID {
  readonly type: 'UUID';
  value: string;
}

export type UUIDString = string;

// Database Event Model (Clean schema based on db_schema.sql)
export interface DatabaseEvent {
  id: UUIDString;
  polymarket_id: string;

  // Identity
  ticker?: string | null;
  slug?: string | null;
  title: string;
  description?: string | null;
  resolution_source?: string | null;

  // Dates - All TIMESTAMPTZ
  start_date?: Date | null;
  creation_date?: Date | null;
  end_date?: Date | null;
  published_at?: Date | null;
  closed_time?: Date | null;

  // Media
  image?: string | null;
  icon?: string | null;

  // Flags
  active: boolean;
  closed: boolean;
  archived: boolean;
  is_new: boolean;
  featured: boolean;
  restricted: boolean;
  competitive: number;

  // Additional boolean flags from schema
  cyom: boolean;
  show_all_outcomes: boolean;
  show_market_images: boolean;
  enable_neg_risk: boolean;
  neg_risk_augmented: boolean;
  pending_deployment: boolean;
  deploying: boolean;

  // Volume Metrics - All NUMERIC
  liquidity?: number | null;
  volume?: number | null;
  open_interest?: number | null;
  volume_24h?: number | null;
  volume_1w?: number | null;
  volume_1m?: number | null;
  volume_1y?: number | null;
  liquidity_amm?: number | null;
  liquidity_clob?: number | null;

  // Other Numbers
  comment_count: number;

  // Classification
  category?: string | null;
  subcategory?: string | null;
  sort_by?: string | null;

  // Source API timestamps (audit trail from Polymarket)
  source_created_at?: Date | null;
  source_updated_at?: Date | null;

  // Timestamps
  created_at: Date;
  updated_at: Date;
}

// Database Market Model (EXACTLY from db_schema.sql)
export interface DatabaseMarket {
    id: UUIDString;
    event_id: UUIDString;
    polymarket_id: string;

    // Core content (from schema lines 101-105)
    question: string;
    condition_id?: string | null;
    slug?: string | null;
    resolution_source?: string | null;
    description?: string | null;

    // Dates (from schema lines 65-67, 140-142)
    start_date?: Date | null;
    end_date?: Date | null;
    closed_time?: Date | null;
    published_at?: Date | null;
    source_created_at?: Date | null;
    source_updated_at?: Date | null;
    end_date_iso?: string | null;
    start_date_iso?: string | null;

    // Media (schema lines 117-118)
    image?: string | null;
    icon?: string | null;

    // Arrays from JSON (schema lines 72-74)
    outcomes?: string[] | null;
    outcomes_prices?: number[] | null;
    clob_token_ids?: string[] | null;
    // Flags (schema lines 127-149)
    active: boolean;
    closed: boolean;
    archived: boolean;
    is_new: boolean;
    featured: boolean;
    restricted: boolean;
    wide_format: boolean;
    sent_discord: boolean;
    ready_for_cron: boolean;
    ready: boolean;
    funded: boolean;
    cyom: boolean;
    fpmm_live: boolean;
    clear_book_on_start: boolean;
    manual_activation: boolean;
    neg_risk_other: boolean;
    pagerduty_notification: boolean;
    approved: boolean;
    pending_deployment: boolean;
    deploying: boolean;
    rfq_enabled: boolean;
    holding_rewards_enabled: boolean;
    fees_enabled: boolean;

    // Numbers (schema lines 75-88, 90-91)
    liquidity?: number | null;
    liquidity_num?: number | null;
    volume?: number | null;
    volume_num?: number | null;
    volume_24h?: number | null;
    volume_1w?: number | null;
    volume_1m?: number | null;
    volume_1y?: number | null;
    volume_1w_amm?: number | null;
    volume_1m_amm?: number | null;
    volume_1y_amm?: number | null;
    volume_1w_clob?: number | null;
    volume_1m_clob?: number | null;
    volume_1y_clob?: number | null;
    fee?: number | null;
    spread?: number | null;
    competitive?: number | null;

    // Price changes (schema lines 175-183)
    one_day_price_change?: number | null;
    one_hour_price_change?: number | null;
    one_week_price_change?: number | null;
    one_month_price_change?: number | null;
    one_year_price_change?: number | null;
    last_trade_price?: number | null;
    best_bid?: number | null;
    best_ask?: number | null;

    // Misc fields (schema lines 181-184, 186-187)
    market_type?: string | null;
    category?: string | null;
    market_maker_address?: string | null;
    updated_by?: number | null;
    mailchimp_tag?: string | null;
    twitter_card_location?: string | null;
    twitter_card_last_value?: string | null;
    twittercardlastrefreshed?: string | null;
    twittercardlastvalidated?: string | null;

    // Rewards (schema lines 92-93)
    rewards_min_size?: number | null;
    rewards_max_speed?: number | null;

    // Additional fields from schema
    volume1moclob?: number | null;
    resolvedby?: string | null;
    enableorderbook?: boolean;
    groupitemtitle?: string | null;
    groupitemtreshold?: string | null;
    questionid?: string | null;
    submittedby?: string | null;
    umaenddate?: string | null;
    umaenddateiso?: string | null;
    hasreviewddates?: boolean;
    uma_resolution_stat?: string | null;
    uma_resolution_status?: string | null;
    uma_resolution_statuses?: any | null;

    // Creator info
    creator?: string | null;

    // Timestamps
    created_at: Date;
    updated_at: Date;
}
// Database Tag Model
export interface DatabaseTag {
  id: UUIDString;
  polymarket_id: string;
  label: string;
  slug: string;
  force_show: boolean;
  updated_at: Date;
}

// Database Event Tag Model (Many-to-many join table)
export interface DatabaseEventTag {
  event_id: UUIDString;
  tag_id: UUIDString;
}


// =============================================================================
// Polymarket API Response Types
// =============================================================================

// Base API Response Structure
export interface PolymarketApiResponse<T> {
  success: boolean;
  data?: T;
  error?: string;
  message?: string;
}

// Polymarket Event API Response (Based on actual JSON structure)
export interface PolymarketEvent {
  id: string;
  ticker: string;
  slug: string;
  title: string;
  description: string;
  resolutionSource: string;
  startDate: string;
  creationDate: string;
  endDate: string;
  image: string;
  icon: string;
  active: boolean;
  closed: boolean;
  archived: boolean;
  new: boolean;
  featured: boolean;
  restricted: boolean;
  liquidity: number;
  volume: number;
  openInterest: number;
  sortBy: string;
  category: string;
  published_at: string;
  createdAt: string;
  updatedAt: string;
  commentsEnabled: boolean;
  competitive: number;
  volume24hr: number;
  volume1wk: number;
  volume1mo: number;
  volume1yr: number;
  liquidityAmm: number;
  liquidityClob: number;
  commentCount: number;
  markets: PolymarketMarket[];
  tags: PolymarketTag[];
  cyom: boolean;
  closedTime: string;
  showAllOutcomes: boolean;
  showMarketImages: boolean;
  enableNegRisk: boolean;
  negRiskAugmented: boolean;
  pendingDeployment: boolean;
  deploying: boolean;
}

// Polymarket Tag API Response
export interface PolymarketTag {
  id: string;
  label: string;
  slug: string;
  forceShow: boolean;
  updatedAt: string;
}

// Gamma API Event Response (New)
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

// Polymarket Market API Response (Based on actual JSON structure)
export interface PolymarketMarket {
  id: string;
  question: string;
  conditionId: string;
  slug: string;
  resolutionSource: string;
  endDate: string;
  category: string;
  liquidity: string;
  startDate: string;
  fee: string;
  image: string;
  icon: string;
  description: string;
  outcomes: string;
  outcomePrices: string;
  volume: string;
  active: boolean;
  marketType: string;
  closed: boolean;
  marketMakerAddress: string;
  updatedBy: number;
  createdAt: string;
  updatedAt: string;
  closedTime: string;
  wideFormat: boolean;
  new: boolean;
  sentDiscord: boolean;
  mailchimpTag: string;
  featured: boolean;
  submitted_by: string;
  twitterCardLocation: string;
  twitterCardLastRefreshed: string;
  twitterCardLastValidated: string;
  archived: boolean;
  resolvedBy: string;
  restricted: boolean;
  groupItemTitle: string;
  groupItemThreshold: string;
  questionID: string;
  umaEndDate: string;
  enableOrderBook: boolean;
  umaResolutionStatus: string;
  volumeNum: number;
  liquidityNum: number;
  endDateIso: string;
  startDateIso: string;
  umaEndDateIso: string;
  hasReviewedDates: boolean;
  readyForCron: boolean;
  volume24hr: number;
  volume1wk: number;
  volume1mo: number;
  volume1yr: number;
  clobTokenIds: string;
  fpmmLive: boolean;
  volume1wkAmm: number;
  volume1moAmm: number;
  volume1yrAmm: number;
  volume1wkClob: number;
  volume1moClob: number;
  volume1yrClob: number;
  creator: string;
  ready: boolean;
  funded: boolean;
  cyom: boolean;
  competitive: number;
  pagerDutyNotificationEnabled: boolean;
  approved: boolean;
  rewardsMinSize: number;
  rewardsMaxSpread: number;
  spread: number;
  oneDayPriceChange: number;
  oneHourPriceChange: number;
  oneWeekPriceChange: number;
  oneMonthPriceChange: number;
  oneYearPriceChange: number;
  lastTradePrice: number;
  bestBid: number;
  bestAsk: number;
  clearBookOnStart: boolean;
  manualActivation: boolean;
  negRiskOther: boolean;
  umaResolutionStatuses: string;
  pendingDeployment: boolean;
  deploying: boolean;
  rfqEnabled: boolean;
  holdingRewardsEnabled: boolean;
  feesEnabled: boolean;
  
  // Legacy compatibility - set by ingestion system
  event_id?: string; // Added by ingestion system when linking market to event
}

// Gamma API Market Response (New)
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

// Polymarket Price API Response (Legacy - for backward compatibility)
export interface PolymarketPrice {
  token_id: string;
  price: number;
  timestamp: string;
}

// Gamma API Price Response (New)
export interface GammaPrice {
  token_id: string;
  price: number;
  timestamp: string;
  change_24h?: number;
  volume_24h?: number;
  liquidity?: number;
}

// =============================================================================
// BullMQ Job Types
// =============================================================================

export interface FetchEventsJobData {
  limit?: number;
  offset?: number;
  category?: string;
  active?: boolean;
}

// =============================================================================
// BullMQ Job Types
// =============================================================================

export interface ProcessEventData {
  event: PolymarketEvent;
}

export interface ProcessMarketData {
  market: PolymarketMarket;
  eventId: UUIDString;
}

export type JobType = 'fetch-events' | 'process-event' | 'process-market';

export interface JobResult {
  success: boolean;
  processed?: number;
  errors?: string[];
  timestamp: Date;
}

// =============================================================================
// Configuration Types
// =============================================================================

export interface RedisConfig {
  host: string;
  port: number;
  password?: string;
  db: number;
  maxRetriesPerRequest: number;
  lazyConnect: boolean;
  keepAlive: number;
  family: 4 | 6;
}

export interface BullMQConfig {
  connection: RedisConfig;
  defaultJobOptions: {
    removeOnComplete: number;
    removeOnFail: number;
    attempts: number;
    backoff: {
      type: string;
      delay: number;
    };
  };
  concurrency: {
    eventProcessor: number;
    marketProcessor: number;
    // semanticAnalysis: number; // REMOVED - tables don't exist
  };
}

export interface ApiConfig {
  polymarket: {
    baseUrl: string;
    wsUrl: string;
    timeout: number;
    retries: number;
    retryDelay: number;
    rateLimit: {
      requestsPerSecond: number;
      burstSize: number;
    };
  };
}

export interface DatabaseConfig {
  host: string;
  port: number;
  database: string;
  username: string;
  password: string;
  ssl: boolean;
  maxConnections: number;
  idleTimeoutMillis: number;
  connectionTimeoutMillis: number;
}

export interface LoggingConfig {
  level: 'trace' | 'debug' | 'info' | 'warn' | 'error' | 'fatal';
  prettyPrint: boolean;
  timestamp: boolean;
  cliColors: boolean;
  file?: {
    enabled: boolean;
    path: string;
    maxSize: string;
    maxFiles: number;
  };
}

// =============================================================================
// Utility Types
// =============================================================================

export type DeepPartial<T> = {
  [P in keyof T]?: T[P] extends object ? DeepPartial<T[P]> : T[P];
};

export type RequiredFields<T, K extends keyof T> = T & Required<Pick<T, K>>;

export type OptionalFields<T, K extends keyof T> = Omit<T, K> & Partial<Pick<T, K>>;

// API Stability Types - Handle Polymarket API instability
export type SafeNumber = number | null | undefined;
export type SafeString = string | null | undefined;
export type SafeDate = Date | string | null | undefined;
export type SafeArray<T> = T[] | null | undefined;

// Default value handlers for API instability
export interface DefaultValueConfig {
  numberDefault: number;
  stringDefault: null;
  dateDefault: null;
  arrayDefault: [];
  booleanDefault: boolean;
}

// Validation helpers for API responses
export interface FieldValidation<T> {
  field: keyof T;
  required: boolean;
  defaultValue: any;
  validator?: (value: any) => boolean;
}

// API response wrapper with stability handling
export interface ApiResponseWrapper<T> {
  data?: T;
  success: boolean;
  error?: string;
  warnings?: string[];
  fieldErrors?: Array<{ field: string; error: string }>;
  timestamp: Date;
  source: 'polymarket-api' | 'cache' | 'database';
}

// Batch processing configuration
export interface BatchProcessingConfig {
  batchSize: number;
  maxConcurrency: number;
  retryAttempts: number;
  retryDelay: number;
  timeoutMs: number;
  skipOnError: boolean;
}

// Field mapping for API to database conversion
export interface FieldMapping {
  apiField: string;
  dbField: string;
  transform?: (value: any) => any;
  defaultValue?: any;
  required?: boolean;
}

export type EventStatus = 'active' | 'closed' | 'archived' | 'restricted';

export type MarketType = 'binary' | 'categorical' | 'free_response';

export type ResolutionStatus = 'pending' | 'resolved' | 'cancelled';

// =============================================================================
// Field Mapping Utilities for API Compatibility
// =============================================================================

/**
 * Gets start date from Polymarket event (handles both camelCase and snake_case)
 */
export function getEventStartDate(event: PolymarketEvent | GammaEvent): string | undefined {
  const polymarketEvent = event as PolymarketEvent;
  const gammaEvent = event as GammaEvent;
  return polymarketEvent.startDate || gammaEvent.start_date;
}

/**
 * Gets end date from Polymarket event (handles both camelCase and snake_case)
 */
export function getEventEndDate(event: PolymarketEvent | GammaEvent): string | undefined {
  const polymarketEvent = event as PolymarketEvent;
  const gammaEvent = event as GammaEvent;
  return polymarketEvent.endDate || gammaEvent.end_date;
}

/**
 * Gets volume from Polymarket event (handles both camelCase and snake_case)
 */
export function getEventVolume(event: PolymarketEvent | GammaEvent): number | undefined {
  const polymarketEvent = event as PolymarketEvent;
  const gammaEvent = event as GammaEvent;
  return polymarketEvent.volume || gammaEvent.volume_total;
}

/**
 * Gets 24h volume from Polymarket event (handles both camelCase and snake_case)
 */
export function getEventVolume24h(event: PolymarketEvent | GammaEvent): number | undefined {
  const polymarketEvent = event as PolymarketEvent;
  const gammaEvent = event as GammaEvent;
  return polymarketEvent.volume24hr || gammaEvent.volume_24h;
}

/**
 * Gets condition ID from Polymarket market (handles both camelCase and snake_case)
 */
export function getMarketConditionId(market: PolymarketMarket | GammaMarket): string | undefined {
  const polymarketMarket = market as PolymarketMarket;
  const gammaMarket = market as GammaMarket;
  return polymarketMarket.conditionId || gammaMarket.condition_id;
}

/**
 * Gets market type from Polymarket market (handles both camelCase and snake_case)
 */
export function getMarketType(market: PolymarketMarket | GammaMarket): string | undefined {
  const polymarketMarket = market as PolymarketMarket;
  const gammaMarket = market as GammaMarket;
  return polymarketMarket.marketType || gammaMarket.market_type;
}

/**
 * Gets outcome titles from Polymarket market (handles both string array and parsed)
 */
export function getMarketOutcomeTitles(market: PolymarketMarket | GammaMarket): string[] {
  const polymarketMarket = market as PolymarketMarket;
  const gammaMarket = market as GammaMarket;

  if (polymarketMarket.outcomes) {
    try {
      return JSON.parse(polymarketMarket.outcomes);
    } catch {
      return [];
    }
  }

  return gammaMarket.outcome_titles || [];
}

/**
 * Gets outcome prices from Polymarket market (handles both string array and parsed)
 */
export function getMarketOutcomePrices(market: PolymarketMarket | GammaMarket): number[] {
  const polymarketMarket = market as PolymarketMarket;
  const gammaMarket = market as GammaMarket;

  if (polymarketMarket.outcomePrices) {
    try {
      return JSON.parse(polymarketMarket.outcomePrices).map((p: any) => Number(p));
    } catch {
      return [];
    }
  }

  return gammaMarket.outcome_prices || [];
}

/**
 * Gets best bid from Polymarket market (handles both camelCase and snake_case)
 */
export function getMarketBestBid(market: PolymarketMarket | GammaMarket): number | undefined {
  const polymarketMarket = market as PolymarketMarket;
  const gammaMarket = market as GammaMarket;
  return polymarketMarket.bestBid || gammaMarket.best_bid;
}

/**
 * Gets best ask from Polymarket market (handles both camelCase and snake_case)
 */
export function getMarketBestAsk(market: PolymarketMarket | GammaMarket): number | undefined {
  const polymarketMarket = market as PolymarketMarket;
  const gammaMarket = market as GammaMarket;
  return polymarketMarket.bestAsk || gammaMarket.best_ask;
}

/**
 * Gets tags array from Polymarket event (handles both string[] and PolymarketTag[])
 */
export function getEventTags(event: PolymarketEvent | GammaEvent): string[] {
  const polymarketEvent = event as PolymarketEvent;
  const gammaEvent = event as GammaEvent;

  if (polymarketEvent.tags && Array.isArray(polymarketEvent.tags)) {
    // Handle PolymarketTag[] format
    if (polymarketEvent.tags.length > 0 && typeof polymarketEvent.tags[0] === 'object') {
      return (polymarketEvent.tags as unknown as PolymarketTag[]).map(tag => tag.label);
    }
    // Handle string[] format
    return polymarketEvent.tags as unknown as string[];
  }

  return gammaEvent.tags || [];
}

/**
 * Gets subcategory from event (handles both PolymarketEvent and GammaEvent)
 */
export function getEventSubcategory(event: PolymarketEvent | GammaEvent): string | undefined {
  const gammaEvent = event as GammaEvent;
  return gammaEvent.subcategory;
}

/**
 * Gets sort by field from event (handles both PolymarketEvent and GammaEvent)
 */
export function getEventSortBy(event: PolymarketEvent | GammaEvent): string | undefined {
  const polymarketEvent = event as PolymarketEvent;
  const gammaEvent = event as GammaEvent;
  return polymarketEvent.sortBy || gammaEvent.sort_by;
}

export interface ApiResponse<T = any> {
  success: boolean;
  data?: T;
  error?: string;
  message?: string;
  timestamp: Date;
}

export interface PaginationParams {
  limit: number;
  offset: number;
  sortBy?: string;
  sortOrder?: 'asc' | 'desc';
}

export interface FilterParams {
  category?: string;
  active?: boolean;
  closed?: boolean;
  featured?: boolean;
  tags?: string[];
  dateRange?: {
    start: Date;
    end: Date;
  };
}

export interface IngestionStats {
  totalEvents: number;
  activeEvents: number;
  totalMarkets: number;
  activeMarkets: number;
  lastIngestedAt: Date;
  processingErrors: number;
  avgProcessingTime: number;
}

// =============================================================================
// Error Types
// =============================================================================

export class IngestionError extends Error {
  constructor(
    message: string,
    public readonly code: string,
    public readonly details?: any
  ) {
    super(message);
    this.name = 'IngestionError';
  }
}

export class ApiError extends IngestionError {
  constructor(
    message: string,
    public readonly statusCode: number,
    details?: any
  ) {
    super(message, 'API_ERROR', details);
    this.name = 'ApiError';
  }
}

export class ValidationError extends IngestionError {
  constructor(message: string, public readonly field: string) {
    super(message, 'VALIDATION_ERROR', { field });
    this.name = 'ValidationError';
  }
}

export class DatabaseError extends IngestionError {
  constructor(message: string, public readonly query?: string) {
    super(message, 'DATABASE_ERROR', { query });
    this.name = 'DatabaseError';
  }
}

// =============================================================================
// Message Types for Live Mode
// =============================================================================

export interface MarketUpdateMessage {
  type: 'market_update';
  id: string;
  data: PolymarketMarket & {
    marketId?: string;
  };
}

export interface EventUpdateMessage {
  type: 'event_update';
  id: string;
  data: PolymarketEvent;
}

export interface PriceUpdateMessage {
  type: 'price_update';
  id: string;
  data: {
    marketId: string;
    tokenId: string;
    price: number;
    change24h?: number;
    prices?: number[];
    timestamp: number;
  };
}

export interface ResolutionUpdateMessage {
  type: 'resolution_update';
  id: string;
  data: {
    marketId: string;
    eventId: string;
    outcome: string;
    resolvedAt: number | string;
    timestamp: number;
    resolvedBy?: string;
  };
}

export interface TradeUpdateMessage {
  type: 'trade_update';
  id: string;
  data: {
    marketId: string;
    outcome: string;
    size: number;
    price: number;
    side: 'buy' | 'sell';
    timestamp: number;
  };
}

export interface OrderBookUpdateMessage {
  type: 'orderbook_update';
  id: string;
  data: {
    marketId: string;
    outcome: string;
    bids: Array<{ price: number; size: number }>;
    asks: Array<{ price: number; size: number }>;
    timestamp: number;
  };
}

// =============================================================================
// Export all types
// =============================================================================

// Future extensions:
// export * from './polymarket-api'; // More specific API types
// export * from './database'; // Database-specific types
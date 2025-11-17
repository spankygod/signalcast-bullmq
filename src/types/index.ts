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

// Database Event Model (Complete 69-field schema)
export interface DatabaseEvent {
  id: UUIDString;
  polymarket_id: string;

  // Identity (7 fields)
  ticker?: string | null;
  slug?: string | null;
  title: string;
  description?: string | null;
  resolution_source?: string | null;
  subtitle?: string | null;
  url?: string | null;

  // Dates (8 fields) - All TIMESTAMPTZ
  start_date?: Date | null;
  creation_date?: Date | null;
  end_date?: Date | null;
  published_at?: Date | null;
  created_at_raw?: Date | null;
  updated_at_raw?: Date | null;
  closed_time?: Date | null;
  resolve_time?: Date | null;

  // Media (5 fields)
  image?: string | null;
  icon?: string | null;
  banner_image?: string | null;
  card_image?: string | null;
  featured_image?: string | null;

  // Classification (3 fields)
  category?: string | null;
  subcategory?: string | null;
  sport?: string | null;

  // Flags (25 fields) - All BOOLEAN with defaults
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

  // Volume Metrics (12 fields) - All NUMERIC with 0 defaults
  liquidity: number;
  volume_total: number;
  open_interest: number;
  competitive: number;
  volume_24h: number;
  volume_1wk: number;
  volume_1mo: number;
  volume_1yr: number;
  liquidity_amm: number;
  liquidity_clob: number;
  volume_24h_amm: number;
  volume_24h_clob: number;

  // Other Numbers (3 fields)
  comment_count: number;
  share_volume: number;
  total_shares: number;

  // Arrays (3 fields) - All TEXT[]
  tags: string[];
  outcomes?: string[] | null;
  outcome_prices?: string[] | null;

  // Other Fields (3 fields)
  sort_by?: string | null;
  question_id?: string | null;
  rules?: string | null;

  // Metadata (2 fields)
  last_ingested_at: Date;
  ingestion_version?: number | null;
}

// Database Market Model (Complete 78-field schema)
export interface DatabaseMarket {
  id: UUIDString;
  polymarket_id: string;
  event_id: UUIDString;

  // Identity (8 fields)
  question?: string | null;
  description?: string | null;
  slug?: string | null;
  condition_id?: string | null;
  resolution_source?: string | null;
  market_type?: string | null;
  short_description?: string | null;
  long_description?: string | null;

  // Dates (10 fields) - All TIMESTAMPTZ
  start_date?: Date | null;
  end_date?: Date | null;
  closed_time?: Date | null;
  created_at_raw?: Date | null;
  updated_at_raw?: Date | null;
  resolve_time?: Date | null;
  uma_end_date?: Date | null;
  game_start_time?: Date | null;
  game_end_time?: Date | null;
  last_price_update?: Date | null;

  // ISO Date Strings (4 fields)
  end_date_iso?: string | null;
  start_date_iso?: string | null;
  uma_end_date_iso?: string | null;
  resolve_time_iso?: string | null;

  // Arrays (8 fields) - Various array types
  outcome_titles: string[];
  outcome_prices: string[];
  clob_token_ids: string[];
  uma_resolution_statuses: string[];
  outcomes?: string[] | null;
  outcome_token_ids?: string[] | null;
  collateral_tokens?: string[] | null;
  price_history?: string[] | null;

  // Media (8 fields)
  image?: string | null;
  icon?: string | null;
  banner_image?: string | null;
  card_image?: string | null;
  twitter_card_location?: string | null;
  twitter_card_last_refreshed?: string | null;
  twitter_card_last_validated?: string | null;
  custom_image?: string | null;

  // Addresses (10 fields) - All TEXT with null defaults
  market_maker_address?: string | null;
  updated_by?: string | null;
  submitted_by?: string | null;
  resolved_by?: string | null;
  question_id?: string | null;
  mailchimp_tag?: string | null;
  clob_address?: string | null;
  fpmm_address?: string | null;
  uma_address?: string | null;
  rewards_address?: string | null;

  // Flags (32 fields) - All BOOLEAN with defaults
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

  // Core Numbers (8 fields) - All NUMERIC with 0 defaults
  liquidity: number;
  volume_total: number;
  volume_24h: number;
  liquidity_num: number;
  competitive: number;
  min_price: number;
  max_price: number;
  tick_size: number;

  // Optional Numbers (10 fields) - All NUMERIC with null defaults
  fee?: number | null;
  volume_num?: number | null;
  group_item_threshold?: number | null;
  rewards_min_size?: number | null;
  rewards_max_spread?: number | null;
  spread?: number | null;
  maker_fee?: number | null;
  taker_fee?: number | null;
  staking_fee?: number | null;
  protocol_fee?: number | null;

  // Price Changes (7 fields) - All NUMERIC with null defaults
  one_day_price_change?: number | null;
  one_hour_price_change?: number | null;
  one_week_price_change?: number | null;
  one_month_price_change?: number | null;
  one_year_price_change?: number | null;
  one_day_volume_change?: number | null;
  one_hour_volume_change?: number | null;

  // Price Data (8 fields) - All NUMERIC with null defaults
  last_trade_price?: number | null;
  best_bid?: number | null;
  best_ask?: number | null;
  last_price?: number | null;
  current_price?: number | null;
  reference_price?: number | null;
  settlement_price?: number | null;
  final_price?: number | null;

  // Volume Breakdown (12 fields) - All NUMERIC with 0 defaults
  volume_1wk: number;
  volume_1mo: number;
  volume_1yr: number;
  volume_1wk_amm: number;
  volume_1mo_amm: number;
  volume_1yr_amm: number;
  volume_1wk_clob: number;
  volume_1mo_clob: number;
  volume_1yr_clob: number;
  volume_24h_amm: number;
  volume_24h_clob: number;
  share_volume: number;

  // Other Numbers (5 fields)
  open_interest: number;
  total_trades: number;
  unique_traders: number;
  funding_rate: number;
  settlement_fee_rate: number;

  // Resolution Data (6 fields)
  group_item_title?: string | null;
  uma_resolution_status?: string | null;
  creator?: string | null;
  resolution_title?: string | null;
  winner_index?: number | null;
  winning_outcome?: string | null;

  // Metadata (3 fields)
  last_ingested_at: Date;
  ingestion_version?: number | null;
  data_source?: string | null;
}

// Database Semantic Group Model (Vector embedding support for AI/ML classification)
export interface DatabaseSemanticGroup {
  id: UUIDString;
  name: string;
  embedding: number[]; // Vector(1536) - OpenAI embedding dimension
  embedding_model?: string | null; // e.g., 'text-embedding-ada-002'
  description?: string | null;
  category?: string | null;
  confidence_threshold?: number | null;
  is_active: boolean;
  created_at: Date;
  updated_at?: Date | null;
  event_count?: number | null;
  last_used?: Date | null;
}

// Database Event Group Link Model (Many-to-many relationship with confidence scores)
export interface DatabaseEventGroupLink {
  id: UUIDString;
  event_id: UUIDString;
  group_id: UUIDString;
  confidence: number; // 0.0 to 1.0 - AI/ML confidence score
  match_reason?: string | null; // Why this event belongs to this group
  embedding_similarity?: number | null; // Cosine similarity score
  manual_override: boolean; // Whether this was manually set
  created_at: Date;
  updated_at?: Date | null;
  created_by?: string | null; // User ID if manual
  verified: boolean; // Whether the relationship has been verified
  notes?: string | null; // Additional context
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

// Polymarket Event API Response (Legacy - for backward compatibility)
export interface PolymarketEvent {
  id: string;
  slug: string;
  title: string;
  description?: string;
  ticker?: string;
  image?: string;
  icon?: string;
  category?: string;

  // Dates
  start_date?: string;
  creation_date?: string;
  end_date?: string;
  published_at?: string;
  created_at?: string;
  updated_at?: string;
  closed_time?: string;

  // Flags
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

  // Numbers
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

  comment_count?: number;

  // Arrays
  tags: string[];

  // Misc
  sort_by?: string;

  // Nested markets
  markets?: PolymarketMarket[];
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

// Polymarket Market API Response (Legacy - for backward compatibility)
export interface PolymarketMarket {
  id: string;
  event_id: string;
  question: string;
  description?: string;
  slug: string;
  condition_id: string;
  market_type?: string;

  // Dates
  start_date?: string;
  end_date?: string;
  closed_time?: string;
  created_at?: string;
  updated_at?: string;
  end_date_iso?: string;
  start_date_iso?: string;
  uma_end_date?: string;
  uma_end_date_iso?: string;

  // Arrays
  outcome_titles: string[];
  outcome_prices: number[];
  clob_token_ids: string[];
  uma_resolution_statuses: string[];

  // Media
  image?: string;
  icon?: string;
  twitter_card_location?: string;
  twitter_card_last_refreshed?: string;
  twitter_card_last_validated?: string;

  // Addresses
  market_maker_address?: string;
  updated_by?: string;
  submitted_by?: string;
  question_id?: string;
  mailchimp_tag?: string;

  // Flags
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

  // Numbers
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

  volume_1wk?: number;
  volume_1mo?: number;
  volume_1yr?: number;

  volume_1wk_amm?: number;
  volume_1mo_amm?: number;
  volume_1yr_amm?: number;

  volume_1wk_clob?: number;
  volume_1mo_clob?: number;
  volume_1yr_clob?: number;

  // Misc text
  group_item_title?: string;
  uma_resolution_status?: string;
  creator?: string;

  // Resolution data
  resolution_title?: string;
  outcome?: string;
  winner?: string;
  is_resolved?: boolean;
  resolve_time?: string;
  resolved_by?: string;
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

export interface FetchEventsJobData {
  limit?: number;
  offset?: number;
  category?: string;
  active?: boolean;
}

export interface ProcessEventData {
  event: PolymarketEvent | GammaEvent;
}

export interface ProcessMarketData {
  market: PolymarketMarket | GammaMarket;
  eventId: UUIDString;
}

export interface SemanticAnalysisData {
  eventId: UUIDString;
  eventTitle: string;
  eventDescription?: string;
}

export type JobType = 'fetch-events' | 'process-event' | 'process-market' | 'semantic-analysis';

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
    semanticAnalysis: number;
  };
}

export interface ApiConfig {
  polymarket: {
    baseUrl: string;
    context7Url: string;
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
// Export all types
// =============================================================================

// Future extensions:
// export * from './polymarket-api'; // More specific API types
// export * from './database'; // Database-specific types
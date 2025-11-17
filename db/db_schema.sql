CREATE EXTENSION IF NOT EXISTS "pgcrypto";
CREATE EXTENSION IF NOT EXISTS "vector";
CREATE TABLE IF NOT EXISTS public.events (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    polymarket_id TEXT UNIQUE NOT NULL,

    -- Identity
    ticker TEXT,
    slug TEXT,
    title TEXT NOT NULL,
    description TEXT,
    resolution_source TEXT,

    -- Dates
    start_date TIMESTAMPTZ,
    creation_date TIMESTAMPTZ,
    end_date TIMESTAMPTZ,
    published_at TIMESTAMPTZ,
    created_at_raw TIMESTAMPTZ,
    updated_at_raw TIMESTAMPTZ,
    closed_time TIMESTAMPTZ,

    -- Media
    image TEXT,
    icon TEXT,

    -- Classification
    category TEXT,

    -- Flags
    active BOOLEAN DEFAULT FALSE,
    closed BOOLEAN DEFAULT FALSE,
    archived BOOLEAN DEFAULT FALSE,
    restricted BOOLEAN DEFAULT FALSE,
    new BOOLEAN DEFAULT FALSE,
    featured BOOLEAN DEFAULT FALSE,
    comments_enabled BOOLEAN DEFAULT FALSE,
    cyom BOOLEAN DEFAULT FALSE,
    show_all_outcomes BOOLEAN DEFAULT FALSE,
    show_market_images BOOLEAN DEFAULT FALSE,
    enable_neg_risk BOOLEAN DEFAULT FALSE,
    neg_risk_augmented BOOLEAN DEFAULT FALSE,
    pending_deployment BOOLEAN DEFAULT FALSE,
    deploying BOOLEAN DEFAULT FALSE,

    -- Numbers
    liquidity NUMERIC DEFAULT 0,
    volume_total NUMERIC DEFAULT 0,
    open_interest NUMERIC DEFAULT 0,
    competitive NUMERIC DEFAULT 0,

    volume_24h NUMERIC DEFAULT 0,
    volume_1wk NUMERIC DEFAULT 0,
    volume_1mo NUMERIC DEFAULT 0,
    volume_1yr NUMERIC DEFAULT 0,

    liquidity_amm NUMERIC DEFAULT 0,
    liquidity_clob NUMERIC DEFAULT 0,

    comment_count NUMERIC DEFAULT 0,

    -- Arrays
    tags TEXT[],

    -- Misc
    sort_by TEXT,

    last_ingested_at TIMESTAMPTZ DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS public.markets (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    polymarket_id TEXT UNIQUE NOT NULL,
    event_id UUID REFERENCES public.events(id) ON DELETE CASCADE,

    -- Identity
    question TEXT,
    description TEXT,
    slug TEXT,
    condition_id TEXT,
    resolution_source TEXT,
    market_type TEXT,

    -- Dates
    start_date TIMESTAMPTZ,
    end_date TIMESTAMPTZ,
    closed_time TIMESTAMPTZ,
    created_at_raw TIMESTAMPTZ,
    updated_at_raw TIMESTAMPTZ,
    end_date_iso TEXT,
    start_date_iso TEXT,
    uma_end_date TIMESTAMPTZ,
    uma_end_date_iso TEXT,

    -- Arrays
    outcome_titles TEXT[],
    outcome_prices TEXT[],
    clob_token_ids TEXT[],
    uma_resolution_statuses TEXT[],

    -- Media
    image TEXT,
    icon TEXT,
    twitter_card_location TEXT,
    twitter_card_last_refreshed TEXT,
    twitter_card_last_validated TEXT,

    -- Addresses
    market_maker_address TEXT,
    updated_by TEXT,
    submitted_by TEXT,
    resolved_by TEXT,
    question_id TEXT,
    mailchimp_tag TEXT,

    -- Flags
    active BOOLEAN,
    closed BOOLEAN,
    archived BOOLEAN,
    restricted BOOLEAN,
    featured BOOLEAN,
    new BOOLEAN,
    sent_discord BOOLEAN,
    enable_orderbook BOOLEAN,
    wide_format BOOLEAN,
    clear_book_on_start BOOLEAN,
    manual_activation BOOLEAN,
    neg_risk_other BOOLEAN,
    fpmm_live BOOLEAN,
    ready BOOLEAN,
    funded BOOLEAN,
    cyom BOOLEAN,
    approved BOOLEAN,
    pagerduty_notification_enabled BOOLEAN,
    ready_for_cron BOOLEAN,
    holding_rewards_enabled BOOLEAN,
    rfq_enabled BOOLEAN,
    fees_enabled BOOLEAN,

    -- Numbers
    liquidity NUMERIC DEFAULT 0,
    fee NUMERIC,
    volume_total NUMERIC DEFAULT 0,
    volume_24h NUMERIC DEFAULT 0,
    volume_num NUMERIC,
    liquidity_num NUMERIC,
    competitive NUMERIC,
    group_item_threshold NUMERIC,
    rewards_min_size NUMERIC,
    rewards_max_spread NUMERIC,
    spread NUMERIC,

    one_day_price_change NUMERIC,
    one_hour_price_change NUMERIC,
    one_week_price_change NUMERIC,
    one_month_price_change NUMERIC,
    one_year_price_change NUMERIC,

    last_trade_price NUMERIC,
    best_bid NUMERIC,
    best_ask NUMERIC,

    volume_1wk NUMERIC,
    volume_1mo NUMERIC,
    volume_1yr NUMERIC,

    volume_1wk_amm NUMERIC,
    volume_1mo_amm NUMERIC,
    volume_1yr_amm NUMERIC,

    volume_1wk_clob NUMERIC,
    volume_1mo_clob NUMERIC,
    volume_1yr_clob NUMERIC,

    -- Misc text
    group_item_title TEXT,
    uma_resolution_status TEXT,
    creator TEXT,

    last_ingested_at TIMESTAMPTZ DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS public.semantic_groups (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    embedding VECTOR(1536),
    description TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS public.event_group_links (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id UUID REFERENCES public.events(id) ON DELETE CASCADE,
    group_id UUID REFERENCES public.semantic_groups(id) ON DELETE CASCADE,

    confidence NUMERIC DEFAULT 0.0,
    created_at TIMESTAMPTZ DEFAULT NOW(),

    UNIQUE (event_id, group_id)
);
CREATE INDEX IF NOT EXISTS idx_events_polymarket
    ON public.events (polymarket_id);

CREATE INDEX IF NOT EXISTS idx_events_category
    ON public.events (category);

CREATE INDEX IF NOT EXISTS idx_events_active_volume
    ON public.events (active, volume_24h DESC);

CREATE INDEX IF NOT EXISTS idx_events_dates
    ON public.events (start_date, end_date);

CREATE INDEX IF NOT EXISTS idx_events_search
    ON public.events (title, slug, ticker);
CREATE INDEX IF NOT EXISTS idx_markets_event
    ON public.markets (event_id);

CREATE INDEX IF NOT EXISTS idx_markets_polymarket
    ON public.markets (polymarket_id);

CREATE INDEX IF NOT EXISTS idx_markets_active_volume
    ON public.markets (active, volume_24h DESC);

CREATE INDEX IF NOT EXISTS idx_markets_dates
    ON public.markets (start_date, end_date);
CREATE INDEX IF NOT EXISTS idx_markets_outcome_titles
    ON public.markets USING gin (outcome_titles);

CREATE INDEX IF NOT EXISTS idx_markets_outcome_prices
    ON public.markets USING gin (outcome_prices);

CREATE INDEX IF NOT EXISTS idx_markets_clob_token_ids
    ON public.markets USING gin (clob_token_ids);

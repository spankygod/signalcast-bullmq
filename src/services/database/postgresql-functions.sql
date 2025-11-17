-- PostgreSQL Functions for Advanced Transaction Management
-- These functions provide distributed locking and deadlock detection capabilities
-- for the SignalCast data ingestion system

-- =============================================================================
-- Advisory Lock Functions
-- =============================================================================

/**
 * Acquires an advisory lock with timeout
 * Uses PostgreSQL's pg_try_advisory_xact_lock with timeout handling
 */
CREATE OR REPLACE FUNCTION acquire_advisory_lock(
    lock_key TEXT,
    timeout_ms INTEGER DEFAULT 30000
) RETURNS JSONB AS $$
DECLARE
    lock_hash BIGINT;
    start_time TIMESTAMP WITH TIME ZONE;
    current_time TIMESTAMP WITH TIME ZONE;
    acquired BOOLEAN;
    elapsed_ms INTEGER;
BEGIN
    -- Hash the lock key to get a consistent numeric value
    lock_hash := hashtext(lock_key);
    start_time := clock_timestamp();

    -- Try to acquire the lock with timeout
    LOOP
        -- Try to get the transactional advisory lock
        SELECT pg_try_advisory_xact_lock(lock_hash) INTO acquired;

        IF acquired THEN
            RETURN jsonb_build_object(
                'acquired', true,
                'timestamp', EXTRACT(EPOCH FROM clock_timestamp()) * 1000,
                'lock_hash', lock_hash,
                'lock_key', lock_key
            );
        END IF;

        -- Check timeout
        current_time := clock_timestamp();
        elapsed_ms := EXTRACT(EPOCH FROM (current_time - start_time)) * 1000;

        IF elapsed_ms >= timeout_ms THEN
            RETURN jsonb_build_object(
                'acquired', false,
                'timestamp', EXTRACT(EPOCH FROM clock_timestamp()) * 1000,
                'timeout_ms', timeout_ms,
                'elapsed_ms', elapsed_ms,
                'lock_hash', lock_hash,
                'lock_key', lock_key
            );
        END IF;

        -- Wait a bit before retrying (100ms)
        PERFORM pg_sleep(0.1);
    END LOOP;
END;
$$ LANGUAGE plpgsql;

/**
 * Releases an advisory lock
 * Note: Transactional advisory locks are automatically released at transaction end
 * This function is provided for completeness and future session-level locks
 */
CREATE OR REPLACE FUNCTION release_advisory_lock(
    lock_key TEXT
) RETURNS BOOLEAN AS $$
DECLARE
    lock_hash BIGINT;
    released BOOLEAN;
BEGIN
    lock_hash := hashtext(lock_key);
    released := pg_advisory_unlock(lock_hash);
    RETURN released;
END;
$$ LANGUAGE plpgsql;

/**
 * Checks if an advisory lock is currently held
 */
CREATE OR REPLACE FUNCTION check_advisory_lock(
    lock_key TEXT
) RETURNS BOOLEAN AS $$
DECLARE
    lock_hash BIGINT;
    is_locked BOOLEAN;
BEGIN
    lock_hash := hashtext(lock_key);

    -- Check if the lock is held by trying to acquire it immediately
    -- and then releasing it if we got it
    SELECT pg_try_advisory_xact_lock(lock_hash) INTO is_locked;

    -- If we got the lock, release it immediately (this means it wasn't locked)
    IF is_locked THEN
        PERFORM pg_advisory_unlock(lock_hash);
        RETURN FALSE; -- Lock was not held
    ELSE
        RETURN TRUE;  -- Lock was held by another session
    END IF;
END;
$$ LANGUAGE plpgsql;

-- =============================================================================
-- Lock Ordering and Coordination Functions
-- =============================================================================

/**
 * Acquires multiple advisory locks in a sorted order to prevent deadlocks
 * This is the key function for preventing lock ordering deadlocks
 */
CREATE OR REPLACE FUNCTION acquire_sorted_advisory_locks(
    lock_keys TEXT[],
    timeout_ms INTEGER DEFAULT 30000
) RETURNS JSONB AS $$
DECLARE
    sorted_keys TEXT[];
    lock_hash BIGINT;
    acquired BOOLEAN;
    start_time TIMESTAMP WITH TIME ZONE;
    current_time TIMESTAMP WITH TIME ZONE;
    elapsed_ms INTEGER;
    acquired_locks JSONB DEFAULT '[]'::JSONB;
    failed_lock TEXT;
BEGIN
    -- Sort the lock keys to ensure consistent ordering
    sorted_keys := ARRAY(SELECT unnest(lock_keys) ORDER BY unnest);

    start_time := clock_timestamp();

    -- Acquire locks one by one in sorted order
    FOREACH lock_key IN ARRAY sorted_keys LOOP
        lock_hash := hashtext(lock_key);
        acquired := FALSE;

        -- Try to acquire this lock
        LOOP
            SELECT pg_try_advisory_xact_lock(lock_hash) INTO acquired;

            IF acquired THEN
                -- Add to acquired locks
                acquired_locks := acquired_locks || jsonb_build_object(
                    'lock_key', lock_key,
                    'lock_hash', lock_hash,
                    'acquired_at', EXTRACT(EPOCH FROM clock_timestamp()) * 1000
                );
                EXIT;
            END IF;

            -- Check timeout
            current_time := clock_timestamp();
            elapsed_ms := EXTRACT(EPOCH FROM (current_time - start_time)) * 1000;

            IF elapsed_ms >= timeout_ms THEN
                failed_lock := lock_key;

                -- Return failure information
                RETURN jsonb_build_object(
                    'success', false,
                    'failed_lock', failed_lock,
                    'acquired_locks', acquired_locks,
                    'timeout_ms', timeout_ms,
                    'elapsed_ms', elapsed_ms,
                    'total_keys', array_length(sorted_keys, 1),
                    'acquired_count', jsonb_array_length(acquired_locks)
                );
            END IF;

            -- Wait before retrying
            PERFORM pg_sleep(0.05);
        END LOOP;
    END LOOP;

    -- All locks acquired successfully
    RETURN jsonb_build_object(
        'success', true,
        'acquired_locks', acquired_locks,
        'total_keys', array_length(sorted_keys, 1),
        'acquired_count', jsonb_array_length(acquired_locks),
        'elapsed_ms', EXTRACT(EPOCH FROM (clock_timestamp() - start_time)) * 1000
    );
END;
$$ LANGUAGE plpgsql;

-- =============================================================================
-- Deadlock Detection and Monitoring Functions
-- =============================================================================

/**
 * Gets current lock information from PostgreSQL
 * Useful for monitoring and debugging deadlock scenarios
 */
CREATE OR REPLACE FUNCTION get_lock_info() RETURNS TABLE (
    lock_type TEXT,
    lock_database TEXT,
    lock_relation TEXT,
    lock_page BIGINT,
    lock_tuple BIGINT,
    lock_virtualxid TEXT,
    lock_transactionid BIGINT,
    lock_classid BIGINT,
    lock_objid BIGINT,
    lock_objsubid BIGINT,
    lock_virtualtransaction TEXT,
    lock_pid INTEGER,
    lock_mode TEXT,
    lock_granted BOOLEAN,
    lock_fastpath BOOLEAN
) AS $$
BEGIN
    RETURN QUERY
    SELECT
        COALESCE(t.relname, 'Unknown') as lock_type,
        d.datname as lock_database,
        COALESCE(t.relname, 'N/A') as lock_relation,
        l.page as lock_page,
        l.tuple as lock_tuple,
        l.virtualxid as lock_virtualxid,
        l.transactionid as lock_transactionid,
        l.classid as lock_classid,
        l.objid as lock_objid,
        l.objsubid as lock_objsubid,
        l.virtualtransaction as lock_virtualtransaction,
        l.pid as lock_pid,
        l.mode as lock_mode,
        l.granted as lock_granted,
        l.fastpath as lock_fastpath
    FROM pg_locks l
    JOIN pg_database d ON l.database = d.oid
    LEFT JOIN pg_class t ON l.relation = t.oid
    WHERE l.pid != pg_backend_pid()  -- Exclude current session
    ORDER BY l.granted, l.pid, l.mode;
END;
$$ LANGUAGE plpgsql;

/**
 * Detects potential deadlock scenarios based on lock patterns
 */
CREATE OR REPLACE FUNCTION detect_deadlock_scenarios() RETURNS TABLE (
    scenario_type TEXT,
    description TEXT,
    severity TEXT,
    involved_pids INTEGER[],
    lock_count BIGINT
) AS $$
BEGIN
    RETURN QUERY

    -- Scenario 1: Circular wait on advisory locks
    SELECT
        'Circular Advisory Lock Wait' as scenario_type,
        'Multiple sessions waiting on each other''s advisory locks' as description,
        CASE
            WHEN COUNT(DISTINCT pid) > 5 THEN 'HIGH'
            WHEN COUNT(DISTINCT pid) > 3 THEN 'MEDIUM'
            ELSE 'LOW'
        END as severity,
        array_agg(DISTINCT pid) as involved_pids,
        COUNT(*) as lock_count
    FROM pg_locks l
    WHERE l.locktype = 'advisory'
      AND l.granted = false
      AND l.mode LIKE '%ShareLock%'
    GROUP BY l.locktype
    HAVING COUNT(DISTINCT pid) > 1

    UNION ALL

    -- Scenario 2: Long-running transaction locks
    SELECT
        'Long-running Transaction Locks' as scenario_type,
        'Transactions holding locks for extended periods' as description,
        CASE
            WHEN MAX(EXTRACT(EPOCH FROM (now() - xact_start))) > 300 THEN 'HIGH'  -- 5 minutes
            WHEN MAX(EXTRACT(EPOCH FROM (now() - xact_start))) > 120 THEN 'MEDIUM' -- 2 minutes
            ELSE 'LOW'
        END as severity,
        array_agg(DISTINCT l.pid) as involved_pids,
        COUNT(*) as lock_count
    FROM pg_locks l
    JOIN pg_stat_activity a ON l.pid = a.pid
    WHERE l.granted = true
      AND a.state = 'active'
      AND a.xact_start IS NOT NULL
      AND EXTRACT(EPOCH FROM (now() - a.xact_start)) > 60  -- 1 minute threshold
    GROUP BY a.query
    HAVING COUNT(*) > 3

    UNION ALL

    -- Scenario 3: Exclusive lock contention
    SELECT
        'Exclusive Lock Contention' as scenario_type,
        'Multiple sessions waiting on exclusive locks' as description,
        CASE
            WHEN COUNT(*) > 10 THEN 'HIGH'
            WHEN COUNT(*) > 5 THEN 'MEDIUM'
            ELSE 'LOW'
        END as severity,
        array_agg(DISTINCT pid) as involved_pids,
        COUNT(*) as lock_count
    FROM pg_locks l
    WHERE l.granted = false
      AND l.mode LIKE '%Exclusive%'
    GROUP BY l.relation, l.mode
    HAVING COUNT(DISTINCT pid) > 1;

END;
$$ LANGUAGE plpgsql;

-- =============================================================================
-- Utility Functions for Event and Market Locking
-- =============================================================================

/**
 * Creates consistent lock keys for events and markets
 */
CREATE OR REPLACE FUNCTION create_lock_keys(
    event_ids TEXT[] DEFAULT NULL,
    market_ids TEXT[] DEFAULT NULL
) RETURNS TEXT[] AS $$
DECLARE
    result TEXT[] DEFAULT '{}';
    event_key TEXT;
    market_key TEXT;
BEGIN
    -- Add event lock keys (alphabetically sorted)
    IF event_ids IS NOT NULL THEN
        FOREACH event_id IN ARRAY event_ids LOOP
            result := result || 'event:' || event_id;
        END LOOP;
    END IF;

    -- Add market lock keys (alphabetically sorted)
    IF market_ids IS NOT NULL THEN
        FOREACH market_id IN ARRAY market_ids LOOP
            result := result || 'market:' || market_id;
        END LOOP;
    END IF;

    -- Sort and return consistent lock keys
    RETURN ARRAY(SELECT unnest(result) ORDER BY unnest);
END;
$$ LANGUAGE plpgsql;

/**
 * Batch operations lock coordinator
 * Ensures consistent locking for batch event and market operations
 */
CREATE OR REPLACE FUNCTION coordinate_batch_locks(
    operation_type TEXT, -- 'events', 'markets', or 'mixed'
    resource_count INTEGER,
    timeout_ms INTEGER DEFAULT 60000
) RETURNS JSONB AS $$
DECLARE
    base_lock_key TEXT;
    batch_lock_key TEXT;
    acquired BOOLEAN;
    start_time TIMESTAMP WITH TIME ZONE;
BEGIN
    base_lock_key := operation_type || '_batch_' || EXTRACT(EPOCH FROM now())::BIGINT;

    -- Try to acquire the batch coordination lock
    SELECT (acquire_advisory_lock(base_lock_key, timeout_ms) ->> 'acquired')::BOOLEAN INTO acquired;

    IF acquired THEN
        RETURN jsonb_build_object(
            'success', true,
            'lock_key', base_lock_key,
            'operation_type', operation_type,
            'resource_count', resource_count,
            'timestamp', EXTRACT(EPOCH FROM clock_timestamp()) * 1000
        );
    ELSE
        RETURN jsonb_build_object(
            'success', false,
            'lock_key', base_lock_key,
            'operation_type', operation_type,
            'timeout_ms', timeout_ms
        );
    END IF;
END;
$$ LANGUAGE plpgsql;

-- =============================================================================
-- Performance Monitoring Functions
-- =============================================================================

/**
 * Gets transaction performance metrics
 */
CREATE OR REPLACE FUNCTION get_transaction_metrics() RETURNS TABLE (
    active_transactions BIGINT,
    blocked_transactions BIGINT,
    longest_running_ms BIGINT,
    avg_lock_wait_ms NUMERIC,
    deadlock_count BIGINT
) AS $$
BEGIN
    RETURN QUERY
    SELECT
        (SELECT COUNT(*) FROM pg_stat_activity WHERE state = 'active' AND xact_start IS NOT NULL) as active_transactions,
        (SELECT COUNT(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock') as blocked_transactions,
        (SELECT COALESCE(EXTRACT(EPOCH FROM (now() - MAX(xact_start))) * 1000, 0)
         FROM pg_stat_activity WHERE state = 'active' AND xact_start IS NOT NULL) as longest_running_ms,
        (SELECT COALESCE(AVG(EXTRACT(EPOCH FROM (now() - query_start)) * 1000), 0)
         FROM pg_stat_activity WHERE wait_event_type = 'Lock') as avg_lock_wait_ms,
        (SELECT COUNT(*) FROM pg_stat_activity WHERE query LIKE '%deadlock%' OR state = 'idle in transaction') as deadlock_count;
END;
$$ LANGUAGE plpgsql;

-- =============================================================================
-- Index Recommendations for Better Performance
-- =============================================================================

-- These indexes help with lock contention monitoring and performance

-- Comment: Add these indexes to your database for optimal performance

/*
-- For event locking performance
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_events_polymarket_id_lock ON events(polymarket_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_events_last_ingested_lock ON events(last_ingested_at) WHERE last_ingested_at > NOW() - INTERVAL '1 day';

-- For market locking performance
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_markets_polymarket_id_lock ON markets(polymarket_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_markets_event_id_lock ON markets(event_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_markets_last_ingested_lock ON markets(last_ingested_at) WHERE last_ingested_at > NOW() - INTERVAL '1 day';

-- For batch operations
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_events_batch_processing ON events(polymarket_id, last_ingested_at) WHERE active = true;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_markets_batch_processing ON markets(polymarket_id, event_id, last_ingested_at) WHERE active = true;
*/
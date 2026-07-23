-- StreamPulse ClickHouse schema
-- Run automatically on first container start via /docker-entrypoint-initdb.d

CREATE DATABASE IF NOT EXISTS streampulse;

-- Raw commerce events (append-only fact table)
CREATE TABLE IF NOT EXISTS streampulse.events_raw
(
    event_id        UUID,
    event_time      DateTime64(3, 'UTC'),
    ingest_time     DateTime64(3, 'UTC') DEFAULT now64(3),
    event_type      LowCardinality(String),
    user_id         String,
    session_id      String,
    product_id      String,
    category        LowCardinality(String),
    price           Float64,
    quantity        UInt16,
    currency        LowCardinality(String),
    country         LowCardinality(String),
    device          LowCardinality(String),
    payment_method  LowCardinality(String),
    is_fraud_signal UInt8,
    metadata        String
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (event_type, event_time, user_id)
TTL toDateTime(event_time) + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

-- 1-minute tumbling window metrics (from stream processor / Flink)
CREATE TABLE IF NOT EXISTS streampulse.metrics_minute
(
    window_start    DateTime64(3, 'UTC'),
    window_end      DateTime64(3, 'UTC'),
    event_type      LowCardinality(String),
    category        LowCardinality(String),
    country         LowCardinality(String),
    event_count     UInt64,
    unique_users    UInt64,
    revenue         Float64,
    avg_price       Float64,
    computed_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (window_start, event_type, category, country);

-- Session aggregates
CREATE TABLE IF NOT EXISTS streampulse.sessions
(
    session_id      String,
    user_id         String,
    session_start   DateTime64(3, 'UTC'),
    session_end     DateTime64(3, 'UTC'),
    duration_sec    UInt32,
    event_count     UInt32,
    page_views      UInt32,
    add_to_carts    UInt32,
    purchases       UInt32,
    revenue         Float64,
    country         LowCardinality(String),
    device          LowCardinality(String),
    converted       UInt8,
    computed_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMMDD(session_start)
ORDER BY (session_start, user_id, session_id);

-- Fraud / anomaly alerts
CREATE TABLE IF NOT EXISTS streampulse.fraud_alerts
(
    alert_id        UUID,
    alert_time      DateTime64(3, 'UTC'),
    user_id         String,
    session_id      String,
    alert_type      LowCardinality(String),
    severity        LowCardinality(String),
    score           Float64,
    reason          String,
    event_id        UUID,
    country         LowCardinality(String),
    amount          Float64,
    computed_at     DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(alert_time)
ORDER BY (alert_time, severity, user_id);

-- Dead-letter / poison messages
CREATE TABLE IF NOT EXISTS streampulse.events_dlq
(
    received_at     DateTime64(3, 'UTC') DEFAULT now64(3),
    topic           String,
    raw_payload     String,
    error_message   String
)
ENGINE = MergeTree
ORDER BY received_at
TTL toDateTime(received_at) + INTERVAL 14 DAY;

-- Dashboard-friendly materialized rollups
CREATE MATERIALIZED VIEW IF NOT EXISTS streampulse.mv_revenue_by_minute
ENGINE = SummingMergeTree
PARTITION BY toYYYYMMDD(minute)
ORDER BY (minute, category, country)
AS
SELECT
    toStartOfMinute(event_time) AS minute,
    category,
    country,
    countIf(event_type = 'purchase') AS purchases,
    sumIf(price * quantity, event_type = 'purchase') AS revenue,
    uniqExactIf(user_id, event_type = 'purchase') AS buyers
FROM streampulse.events_raw
GROUP BY minute, category, country;

CREATE MATERIALIZED VIEW IF NOT EXISTS streampulse.mv_funnel_by_minute
ENGINE = SummingMergeTree
PARTITION BY toYYYYMMDD(minute)
ORDER BY (minute, country)
AS
SELECT
    toStartOfMinute(event_time) AS minute,
    country,
    countIf(event_type = 'page_view') AS page_views,
    countIf(event_type = 'add_to_cart') AS add_to_carts,
    countIf(event_type = 'checkout') AS checkouts,
    countIf(event_type = 'purchase') AS purchases
FROM streampulse.events_raw
GROUP BY minute, country;

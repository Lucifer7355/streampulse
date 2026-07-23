-- StreamPulse Flink SQL pipeline (production-style equivalent of processor/)
-- Submit via:
--   docker compose --profile flink-sql up flink-sql-client
-- Requires Kafka SQL connector jars in flink-jobs/lib (see scripts/download-flink-connectors.sh)

SET 'execution.runtime-mode' = 'streaming';
SET 'table.exec.state.ttl' = '1 h';
SET 'pipeline.name' = 'streampulse-commerce-pipeline';

-- Raw events from Kafka
CREATE TABLE commerce_events (
  event_id STRING,
  event_time TIMESTAMP(3),
  event_type STRING,
  user_id STRING,
  session_id STRING,
  product_id STRING,
  category STRING,
  price DOUBLE,
  quantity INT,
  currency STRING,
  country STRING,
  device STRING,
  payment_method STRING,
  is_fraud_signal INT,
  metadata STRING,
  proc_time AS PROCTIME(),
  WATERMARK FOR event_time AS event_time - INTERVAL '15' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'commerce.events.raw',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'flink-streampulse',
  'scan.startup.mode' = 'latest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE metrics_minute_sink (
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  event_type STRING,
  category STRING,
  country STRING,
  event_count BIGINT,
  unique_users BIGINT,
  revenue DOUBLE,
  avg_price DOUBLE,
  computed_at TIMESTAMP(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'commerce.metrics.minute',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601'
);

-- 1-minute tumbling window metrics (event-time)
INSERT INTO metrics_minute_sink
SELECT
  window_start,
  window_end,
  event_type,
  category,
  country,
  COUNT(*) AS event_count,
  COUNT(DISTINCT user_id) AS unique_users,
  SUM(CASE WHEN event_type = 'purchase' THEN price * quantity ELSE 0 END) AS revenue,
  AVG(price) AS avg_price,
  CURRENT_TIMESTAMP AS computed_at
FROM TABLE(
  TUMBLE(TABLE commerce_events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
GROUP BY window_start, window_end, event_type, category, country;

CREATE TABLE fraud_alerts_sink (
  alert_id STRING,
  alert_time TIMESTAMP(3),
  user_id STRING,
  session_id STRING,
  alert_type STRING,
  severity STRING,
  score DOUBLE,
  reason STRING,
  event_id STRING,
  country STRING,
  amount DOUBLE
) WITH (
  'connector' = 'kafka',
  'topic' = 'commerce.alerts.fraud',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601'
);

-- High-value purchase alerts (CEP-style filter)
INSERT INTO fraud_alerts_sink
SELECT
  UUID() AS alert_id,
  event_time AS alert_time,
  user_id,
  session_id,
  'high_value_purchase' AS alert_type,
  CASE WHEN price * quantity >= 5000 THEN 'critical' ELSE 'high' END AS severity,
  LEAST(0.99, (price * quantity) / 10000.0) AS score,
  CONCAT('Flink detected high-value purchase: ', CAST(price * quantity AS STRING)) AS reason,
  event_id,
  country,
  price * quantity AS amount
FROM commerce_events
WHERE event_type = 'purchase' AND (price * quantity >= 2500 OR is_fraud_signal = 1);

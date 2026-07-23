# StreamPulse — Low-Level Design (LLD)

Companion to [HLD.md](./HLD.md). This document covers schemas, classes, algorithms, APIs, and sequence flows at implementation level.

---

## 1. Module map

```text
producer/
  producer.py              # event synthesis + Kafka publish
processor/
  processor.py             # consume loop, orchestrates windows/fraud/DLQ
  windowing.py             # TumblingWindowAggregator, SessionWindowManager
  fraud.py                 # FraudDetector rules
  test_processor.py        # unit tests
sink/
  sink.py                  # multi-topic consume → ClickHouse batch insert
api/app/
  main.py                  # FastAPI routes
  clickhouse.py            # async HTTP SQL client
  config.py                # settings
dashboard/src/
  App.tsx                  # live UI
  api.ts                   # REST client
clickhouse/init/
  01_schema.sql            # tables + MVs
flink-jobs/sql/
  pipeline.sql             # optional Flink SQL equivalent
```

---

## 2. Event contracts

### 2.1 Raw commerce event (`commerce.events.raw`)

```json
{
  "event_id": "uuid",
  "event_time": "2026-07-23T15:30:00.123+00:00",
  "event_type": "page_view|add_to_cart|checkout|purchase|refund",
  "user_id": "user_01234",
  "session_id": "uuid",
  "product_id": "sku_ele_4242",
  "category": "electronics",
  "price": 199.99,
  "quantity": 1,
  "currency": "USD",
  "country": "IN",
  "device": "android",
  "payment_method": "upi",
  "is_fraud_signal": 0,
  "metadata": "{\"campaign\":\"organic\",\"fraud_injected\":false}"
}
```

| Field | Type | Notes |
|---|---|---|
| `event_id` | UUID string | Idempotency / join key |
| `event_time` | ISO-8601 | Event-time for windows |
| `event_type` | enum-like string | Funnel stage |
| `user_id` | string | Kafka message key |
| `session_id` | UUID string | Session window key |
| `is_fraud_signal` | 0/1 | Producer-injected anomaly |

### 2.2 Minute metric (`commerce.metrics.minute`)

```json
{
  "window_start": "...",
  "window_end": "...",
  "event_type": "purchase",
  "category": "electronics",
  "country": "IN",
  "event_count": 42,
  "unique_users": 30,
  "revenue": 12500.5,
  "avg_price": 210.2,
  "computed_at": "..."
}
```

### 2.3 Session (`commerce.sessions`)

```json
{
  "session_id": "...",
  "user_id": "...",
  "session_start": "...",
  "session_end": "...",
  "duration_sec": 120,
  "event_count": 8,
  "page_views": 4,
  "add_to_carts": 2,
  "purchases": 1,
  "revenue": 199.99,
  "country": "IN",
  "device": "web",
  "converted": 1,
  "computed_at": "..."
}
```

### 2.4 Fraud alert (`commerce.alerts.fraud`)

```json
{
  "alert_id": "uuid",
  "alert_time": "...",
  "user_id": "...",
  "session_id": "...",
  "alert_type": "high_value_purchase|purchase_velocity|geo_anomaly|injected_fraud_flag",
  "severity": "medium|high|critical",
  "score": 0.9,
  "reason": "human readable",
  "event_id": "uuid",
  "country": "IN",
  "amount": 5000.0
}
```

---

## 3. Class design

### 3.1 Class diagram

```text
┌──────────────────────────┐
│ TumblingWindowAggregator │
├──────────────────────────┤
│ size_sec                 │
│ allowed_lateness_sec     │
│ windows: Dict[key,agg]   │
├──────────────────────────┤
│ + add(key, ts, mutate)   │
│ + emit_ready() → rows    │
└──────────────────────────┘

┌──────────────────────┐       ┌──────────────┐
│ SessionWindowManager │──────►│ SessionState │
├──────────────────────┤       ├──────────────┤
│ gap_sec              │       │ user_id      │
│ sessions: Dict       │       │ start/end    │
├──────────────────────┤       │ events[]     │
│ + add(event)         │       │ country/dev  │
│ + close_expired()    │       └──────────────┘
└──────────────────────┘

┌────────────────┐
│ FraudDetector  │
├────────────────┤
│ thresholds     │
│ purchase_times │
│ session_geo    │
├────────────────┤
│ + evaluate(e)  │
└────────────────┘
```

### 3.2 `TumblingWindowAggregator` algorithm

```text
add(key, event_time, mutate):
  start = floor(event_time, size_sec)
  if start < now - (size + lateness):
      DROP  # beyond watermark-style cutoff
  else:
      mutate(windows[(key, start)])

emit_ready():
  for each (key, start) in windows:
      end = start + size
      if now >= end + lateness:
          yield (key, start, end, agg)
          delete window
```

**Complexity:** O(1) amortized add; O(W) emit scan where W = open windows.

### 3.3 `SessionWindowManager` algorithm

```text
add(event):
  sid = event.session_id
  if new: create SessionState
  else: append event; extend session_end; update geo/device

close_expired(now):
  for each session:
      if now - session_end >= gap_sec:
          emit closed session; delete
```

### 3.4 `FraudDetector` algorithm

```text
evaluate(event) → alerts[]:
  if is_fraud_signal: alert(injected)
  if purchase and amount >= threshold: alert(high_value)
  if purchase: slide window deque of timestamps per user
      if count >= velocity_limit: alert(velocity)
  track countries per session_id
      if ≥2 countries and checkout/purchase: alert(geo)
```

**State:** in-memory maps — fine for single-instance demo; Flink keyed state for production scale-out.

---

## 4. Processor orchestration

```text
loop forever:
  for each Kafka message in commerce.events.raw:
      validate required fields
      metrics.add(key=(type,category,country), event_time, mutate)
      sessions.add(event)
      for alert in fraud.evaluate(event):
          produce → commerce.alerts.fraud
      every 2 seconds:
          emit closed metrics → commerce.metrics.minute
          emit closed sessions → commerce.sessions
  on parse/validation error:
      produce → commerce.events.dlq
```

**Important implementation detail:** emit must run on a **timer inside the consume loop**. Continuous traffic prevents `consumer_timeout` from ever firing, so idle-only emit would stall windows.

---

## 5. Sink design

```text
topics = {
  commerce.events.raw      → events_raw
  commerce.metrics.minute  → metrics_minute
  commerce.sessions        → sessions
  commerce.alerts.fraud    → fraud_alerts
  commerce.events.dlq      → events_dlq
}

buffers[topic] append normalized rows
flush when len >= BATCH_SIZE (100) OR every FLUSH_SEC (2s)
INSERT ... FORMAT JSONEachRow via ClickHouse HTTP
retry up to 5 times on failure
```

### Normalization responsibilities

- ISO timestamps → `YYYY-MM-DD HH:MM:SS.mmm`
- type coercion (`price` float, `quantity` int, flags 0/1)
- metadata always stored as string JSON

---

## 6. ClickHouse physical schema (summary)

### `events_raw`

```sql
ORDER BY (event_type, event_time, user_id)
PARTITION BY toYYYYMMDD(event_time)
TTL toDateTime(event_time) + INTERVAL 30 DAY
```

### `metrics_minute` / `sessions`

```sql
ENGINE = ReplacingMergeTree(computed_at)
```

ReplacingMergeTree keeps the row with the latest `computed_at` for the same ORDER BY key — useful under at-least-once reprocessing.

### Materialized views

- `mv_revenue_by_minute` — purchases / revenue / buyers by minute×category×country  
- `mv_funnel_by_minute` — page_view → cart → checkout → purchase by minute×country  

---

## 7. API design (LLD)

| Method | Path | Query | Response |
|---|---|---|---|
| GET | `/health` | — | `{status, clickhouse}` |
| GET | `/api/overview` | `minutes` | KPI object |
| GET | `/api/timeseries/revenue` | `minutes` | `[{minute, revenue, purchases, events}]` |
| GET | `/api/funnel` | `minutes` | `[{stage, count}]` |
| GET | `/api/categories` | `minutes` | category revenue rows |
| GET | `/api/countries` | `minutes` | geo breakdown |
| GET | `/api/alerts` | `limit` | recent fraud alerts |
| GET | `/api/sessions/recent` | `limit` | closed sessions |
| GET | `/api/metrics/windows` | `limit` | tumbling window rows |

### Overview aggregation (logical SQL)

```sql
SELECT
  count() AS events,
  uniqExact(user_id) AS users,
  countIf(event_type = 'purchase') AS purchases,
  sumIf(price * quantity, event_type = 'purchase') AS revenue,
  ...
FROM events_raw
WHERE event_time >= now() - INTERVAL {minutes} MINUTE
```

---

## 8. Sequence diagrams

### 8.1 Purchase with fraud alert

```text
Producer          Kafka              Processor           Sink           ClickHouse
   |                |                    |                 |                |
   |-- purchase --->|                    |                 |                |
   |                |-- poll raw ------->|                 |                |
   |                |                    |-- evaluate ---->|                |
   |                |<-- alert ----------|                 |                |
   |                |-- poll alert ---------------------->|                |
   |                |                    |                 |-- INSERT ----->|
   |                |                    |                 |                |
   |                |                    |  (API later reads fraud_alerts)  |
```

### 8.2 Tumbling window close

```text
t0..t60: events accumulate in windows[(key, floor(t0))]
t75:     now >= window_end + lateness
         emit_metrics → Kafka metrics topic
         Sink INSERT metrics_minute
         Dashboard /api/metrics/windows shows row
```

### 8.3 Session close

```text
events share session_id
last event at T
at T + gap: SessionWindowManager.close_expired emits session
Sink INSERT sessions
/api/sessions/recent + conversion_rate update
```

---

## 9. Producer design

### Sticky sessions

- ~70% chance to reuse an existing active session  
- prune sessions idle > 300s locally  
- weighted event mix: page_view 55%, cart 20%, checkout 10%, purchase 12%, refund 3%  

### Fraud injection

- global `FRAUD_RATE`  
- high price electronics purchases  
- sometimes country = `XX` to trigger geo anomaly  

---

## 10. Dashboard component map

```text
App
├── KPI strip (overview)
├── Revenue AreaChart (timeseries)
├── Funnel BarChart
├── Category table
├── Fraud alerts list
└── Sessions table
```

Refresh: `setInterval(load, 4000)` with `Promise.all` fan-out to API.

---

## 11. Configuration reference

| Variable | Component | Default | Effect |
|---|---|---|---|
| `EVENTS_PER_SECOND` | producer | 40 | ingest rate |
| `FRAUD_RATE` | producer | 0.02 | anomaly density |
| `WINDOW_SECONDS` | processor | 60 | tumbling size |
| `SESSION_GAP_SECONDS` | processor | 90 | session gap |
| `BATCH_SIZE` | sink | 100 | CH insert batch |
| `FLUSH_SEC` | sink | 2 | max buffer age |
| `CORS_ORIGINS` | api | localhost:5173 | browser access |
| `VITE_API_BASE` | dashboard build | http://localhost:8000 | API URL |

---

## 12. Test plan (LLD)

### Unit (`processor/test_processor.py`)

- floor window alignment  
- tumbling emit after lateness  
- session gap close  
- high-value fraud rule  

### Integration (manual / compose)

1. `docker compose up --build -d`  
2. Wait for healthy Kafka + ClickHouse  
3. Assert `events_raw` count increases  
4. Assert fraud alerts appear within seconds  
5. After ~75s assert `metrics_minute` rows  
6. After ~90s idle assert `sessions` rows  
7. `GET /api/overview` returns non-zero KPIs  
8. Dashboard http://localhost:5173 loads  

---

## 13. Extension points (for interviews)

1. Replace Python processor with Flink DataStream / SQL as primary path  
2. Add Schema Registry (Avro/JSON Schema)  
3. Exactly-once with Kafka transactions + idempotent CH inserts  
4. WebSocket push from API  
5. Prometheus metrics on producer/processor/sink  
6. Multi-tenant `tenant_id` dimension in keys + partitions  

---

## Related docs

- [HLD](./HLD.md)
- [Interview guide](./INTERVIEW_GUIDE.md)

# StreamPulse — High-Level Design (HLD)

## 1. Problem statement

Build a **real-time e-commerce analytics platform** that can:

1. Ingest high-volume clickstream + purchase events continuously  
2. Compute **minute-level metrics**, **user sessions**, and **fraud alerts** with low latency  
3. Store results in an **OLAP** engine for fast analytical queries  
4. Serve a **live dashboard** for operators / interview demos  

Target persona: backend / data-engineering portfolio project that demonstrates Kafka, stream processing, ClickHouse, and serving APIs.

---

## 2. Goals & non-goals

### Goals

| ID | Goal |
|---|---|
| G1 | End-to-end streaming pipeline with clear stage boundaries |
| G2 | Windowed aggregations (tumbling + session) |
| G3 | Real-time fraud / anomaly rules with severity |
| G4 | Columnar analytical store with partitions + TTL |
| G5 | One-command Docker demo + live UI |
| G6 | Interview-ready design docs (this file + LLD) |

### Non-goals (v1)

| ID | Non-goal |
|---|---|
| NG1 | Multi-region / multi-AZ HA |
| NG2 | Exactly-once end-to-end across all sinks (at-least-once is acceptable) |
| NG3 | Full schema registry / Avro evolution |
| NG4 | AuthN/AuthZ on dashboard |
| NG5 | Autoscaling / Kubernetes production deploy |

---

## 3. System context (C4 — Level 1)

```text
                    ┌─────────────────────────────────────────┐
                    │              StreamPulse                 │
   Simulated        │                                         │     Human
   traffic    ───►  │  ingest → process → store → serve       │ ◄── operator
                    │                                         │     (browser)
                    └─────────────────────────────────────────┘
```

**Actors**

- **Event producer** — synthesizes commerce traffic (stands in for real apps / SDKs)  
- **Operator** — views live KPIs, funnel, fraud alerts  
- **Engineer** — inspects Flink UI / Kafka / ClickHouse during demos  

---

## 4. Container view (C4 — Level 2)

```text
┌──────────┐   JSON events    ┌────────────┐   consume    ┌────────────────┐
│ Producer │ ───────────────► │   Kafka    │ ───────────► │   Processor    │
│          │   key=user_id    │  (KRaft)   │              │ windows+fraud  │
└──────────┘                  └─────┬──────┘              └────────┬───────┘
                                    │                              │
                                    │◄──── metrics/sessions/alerts─┘
                                    │
                                    │ also raw + derived
                                    ▼
                              ┌──────────┐     HTTP insert     ┌────────────┐
                              │   Sink   │ ──────────────────► │ ClickHouse │
                              └──────────┘                     └─────┬──────┘
                                                                     │ SQL
                                                                     ▼
                                                              ┌──────────┐
                                                              │ FastAPI  │
                                                              └────┬─────┘
                                                                   │ REST
                                                                   ▼
                                                              ┌──────────┐
                                                              │Dashboard │
                                                              └──────────┘

Optional / parallel:
  Flink JobManager + TaskManager (+ Flink SQL profile)
```

### Responsibility matrix

| Container | Responsibility | Tech |
|---|---|---|
| Producer | Generate realistic events + inject fraud | Python, kafka-python |
| Kafka | Durable, ordered, partitioned log | Apache Kafka 3.7 (KRaft) |
| Processor | Tumbling / session windows, fraud, DLQ | Python (Flink-equivalent operators) |
| Flink | Cluster UI + optional SQL jobs | Flink 1.18 |
| Sink | Batch Kafka → ClickHouse | Python, HTTP JSONEachRow |
| ClickHouse | OLAP storage, MVs, TTL | ClickHouse 24.8 |
| API | Query + aggregation for UI | FastAPI |
| Dashboard | Live visualization | React + Recharts |

---

## 5. Data flow (happy path)

```text
1. Producer emits Event → Kafka topic commerce.events.raw (partition key = user_id)
2. Processor consumes raw events (consumer group: streampulse-processor)
3a. Immediate path: FraudDetector → commerce.alerts.fraud
3b. Window path: TumblingWindowAggregator → commerce.metrics.minute (after window + lateness)
3c. Session path: SessionWindowManager → commerce.sessions (after inactivity gap)
3d. Error path: invalid payload → commerce.events.dlq
4. Sink consumes all topics → INSERT into ClickHouse tables
5. ClickHouse MVs maintain minute rollups for revenue / funnel
6. Dashboard polls FastAPI every 4s → operator sees live KPIs
```

### Latency budget (demo / design targets)

| Stage | Typical latency |
|---|---|
| Produce → Kafka available | < 100 ms |
| Fraud alert visible in CH | 1–3 s |
| Tumbling metric close | window size + lateness (~75 s for 60s/15s) |
| Session close | gap seconds after last event (~90 s) |
| Dashboard refresh | 4 s poll |

---

## 6. Kafka topic design

| Topic | Partitions | Key | Consumers | Semantics |
|---|---|---|---|---|
| `commerce.events.raw` | 3 | `user_id` | processor, sink | Source of truth for facts |
| `commerce.metrics.minute` | 3 | — | sink | Derived minute aggregates |
| `commerce.sessions` | 3 | — | sink | Closed session facts |
| `commerce.alerts.fraud` | 3 | — | sink | Alert stream |
| `commerce.events.dlq` | 1 | — | sink | Poison messages |

**Why key by `user_id`?**  
Same user lands on the same partition → ordered processing per user (important for velocity fraud + session continuity on a single processor instance).

---

## 7. Processing model

### 7.1 Tumbling windows (metrics)

- Size: `WINDOW_SECONDS` (default 60)  
- Key: `(event_type, category, country)`  
- Measures: `event_count`, `unique_users`, `revenue`, `avg_price`  
- Late data: events older than `size + allowed_lateness` are dropped (watermark-style)  

Equivalent Flink mental model:

```text
KeyedStream.keyBy(...).window(TumblingEventTimeWindows.of(1 min)).allowedLateness(15s)
```

### 7.2 Session windows

- Gap: `SESSION_GAP_SECONDS` (default 90)  
- Key: `session_id`  
- Output: duration, funnel counts, revenue, conversion flag  

Equivalent Flink mental model:

```text
EventTimeSessionWindows.withGap(Time.seconds(90))
```

### 7.3 Fraud / CEP-style rules

| Rule | Trigger | Severity |
|---|---|---|
| Injected fraud flag | `is_fraud_signal = 1` | high |
| High-value purchase | amount ≥ $2500 | medium / high |
| Purchase velocity | ≥ 4 purchases / 60s / user | critical |
| Geo anomaly | ≥ 2 countries in one session on checkout/purchase | medium |

---

## 8. Storage design (ClickHouse)

| Table | Engine | Why |
|---|---|---|
| `events_raw` | MergeTree | Append-only facts, partition by day |
| `metrics_minute` | ReplacingMergeTree | Idempotent window recomputes |
| `sessions` | ReplacingMergeTree | Session updates keyed by identity |
| `fraud_alerts` | MergeTree | Alert log |
| `events_dlq` | MergeTree | Debug / replay |
| `mv_revenue_by_minute` | SummingMergeTree MV | Dashboard rollups |
| `mv_funnel_by_minute` | SummingMergeTree MV | Funnel rollups |

**TTL:** raw events ~30 days, DLQ ~14 days (via `toDateTime(...)` for DateTime64 compatibility).

---

## 9. Serving design

```text
Browser ──REST──► FastAPI ──HTTP SQL──► ClickHouse
             ▲
             └── CORS allowlisted origins
```

Key endpoints:

- `GET /api/overview` — KPI strip  
- `GET /api/timeseries/revenue` — area chart  
- `GET /api/funnel` — conversion stages  
- `GET /api/categories` — category revenue  
- `GET /api/alerts` — fraud feed  
- `GET /api/sessions/recent` — closed sessions  

Dashboard polls every **4 seconds** (simple, demo-friendly; WebSockets optional later).

---

## 10. Deployment topology

Single-host Docker Compose network `streampulse`:

| Service | Port |
|---|---|
| Dashboard | 5173 |
| API | 8000 |
| Flink JM | 8081 |
| ClickHouse HTTP / native | 8123 / 9000 |
| Kafka | 9092 |

Startup dependencies:

```text
kafka healthy → kafka-init (topics)
clickhouse healthy → clickhouse-init (schema)
kafka-init + clickhouse-init → producer / processor / sink / api
api → dashboard
flink-jm healthy → flink-tm
```

---

## 11. Reliability & failure modes

| Failure | Behavior |
|---|---|
| Kafka down | Producer / processor retry connect loops |
| Invalid event | Processor → DLQ topic → `events_dlq` |
| ClickHouse blip | Sink retries batch insert (5 attempts) |
| Processor restart | Kafka consumer group resumes from committed offsets |
| Late event | Dropped after allowed lateness (metrics path) |
| Duplicate window emit | `ReplacingMergeTree` keeps latest `computed_at` |

**Delivery guarantee (v1):** at-least-once from Kafka → sink. Downstream tables tolerate duplicates via enginededup where applicable.

---

## 12. Scalability path (future)

| Bottleneck | Scale lever |
|---|---|
| Ingest | Increase Kafka partitions + producer instances |
| Processing | Stateless scale-out of processor / Flink parallelism |
| Session state | Move to Flink keyed state / RocksDB backend |
| OLAP | ClickHouse shards + distributed tables |
| API | Stateless replicas behind load balancer |

---

## 13. Security (current vs production)

| Area | v1 (demo) | Production |
|---|---|---|
| Kafka | PLAINTEXT | SASL/SSL |
| ClickHouse | open default user on docker net | RBAC + passwords |
| API | open CORS for localhost | Auth + rate limits |
| Secrets | env vars in compose | Secret manager |

---

## 14. Observability

| Signal | Where |
|---|---|
| Producer throughput logs | `streampulse-producer` |
| Processor emit counters | `streampulse-processor` |
| Sink ingest logs | `streampulse-sink` |
| Flink cluster health | http://localhost:8081 |
| API health | `GET /health` |

---

## 15. Design decisions (ADR-style)

### ADR-001: Kafka as the system spine
**Decision:** All stages communicate via Kafka topics.  
**Why:** Decoupling, replay, fan-out to sink + processor, interview-friendly mental model.

### ADR-002: Python processor + Flink cluster
**Decision:** Default streaming logic runs in Python with Flink-equivalent window semantics; Flink JM/TM always up; Flink SQL optional.  
**Why:** Reliable Windows demos; still shows Flink UI + SQL for interviews.  
**Trade-off:** Not a single JVM Flink job by default — be honest in interviews.

### ADR-003: ClickHouse over Postgres for analytics
**Decision:** Columnar MergeTree store for events + rollups.  
**Why:** Fast aggregations on large event volumes; MV support.

### ADR-004: Polling dashboard (not WebSocket)
**Decision:** 4s HTTP poll.  
**Why:** Simpler demo, fewer moving parts; good enough for portfolio UI.

---

## 16. Related docs

- [LLD — Low-Level Design](./LLD.md)
- [Interview guide](./INTERVIEW_GUIDE.md)
- [Architecture diagram](./architecture.svg)
- [Flink SQL pipeline](../flink-jobs/sql/pipeline.sql)

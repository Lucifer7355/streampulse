# Interview notes

Quick notes I use when talking about StreamPulse in interviews or on my portfolio.

---

## One-liner

Built **StreamPulse** — a real-time e-commerce analytics stack with **Kafka**, windowed stream processing (Flink-style operators + optional Flink SQL), **ClickHouse**, and a live React dashboard. Covers tumbling/session windows, fraud alerts, DLQ, and OLAP rollups.

---

## Resume bullets

- Built an end-to-end **Kafka → stream processor → ClickHouse → API/UI** pipeline for commerce clickstream analytics
- Implemented **tumbling windows** (1-min metrics) and **session windows** (gap-based conversion), with late-data handling and a DLQ
- Added **fraud rules** (high-value, velocity, geo anomaly) that emit severity-scored alerts into ClickHouse
- Modeled ClickHouse with **MergeTree / ReplacingMergeTree**, partitions, TTL, and materialized views
- Packaged everything with **Docker Compose** (plus Flink JobManager UI for demos)

---

## 60-second pitch

1. Batch dashboards are too slow for fraud + live revenue — I wanted second-level visibility.
2. Events go to Kafka; a processor does windows + fraud; results land in ClickHouse; API feeds a live UI.
3. Kafka for durable fan-out, windowed processing for aggregates, ClickHouse for analytical queries.
4. Demo is just `docker compose up` and the dashboard updates every few seconds.
5. Be clear in interviews: default processor is Python with Flink-equivalent window semantics; Flink cluster + SQL path are included.

---

## Questions I prepare for

### Why Kafka?
Durable buffer, replay, consumer groups, partitioning so the same `user_id` stays ordered on one partition.

### Tumbling vs session windows?
Tumbling = fixed slices (1-min metrics). Session = activity closed after an inactivity gap (journeys / conversion).

### Late events?
Watermark-style cutoff: drop metrics events older than `window_size + allowed_lateness`.

### At-least-once vs exactly-once?
v1 is at-least-once. `ReplacingMergeTree(computed_at)` helps with duplicate window rows. Exactly-once would need transactions / idempotent sinks.

### Why ClickHouse?
Columnar scans + `sumIf` / `uniqExact` style aggregations fit this dashboard workload better than row-store Postgres.

### How would you scale it?
More partitions, more processor/Flink parallelism, external keyed state, ClickHouse shards, stateless API replicas.

### Is the processor “real Flink”?
Flink JM/TM run in Compose and Flink SQL lives under `flink-jobs/sql`. The default demo path is a Python processor with the same windowing/fraud ideas so the stack runs reliably locally. I’d migrate the hot path to Flink DataStream/SQL for production.

---

## Demo checklist

```bash
docker compose up --build -d
# wait ~1–2 min
# http://localhost:5173  dashboard
# http://localhost:8000/docs
# http://localhost:8081  Flink
```

Show: climbing KPIs → fraud alerts → funnel → Flink UI → `/api/overview`.

```bash
docker exec -it streampulse-clickhouse clickhouse-client \
  --query "SELECT count() FROM streampulse.events_raw"
```

---

## Doc map

| Doc | Use |
|---|---|
| [HLD.md](./HLD.md) | System design rounds |
| [LLD.md](./LLD.md) | Implementation depth |
| [architecture.svg](./architecture.svg) | README diagram |

## Skills line

`Apache Kafka` · `Stream Processing` · `Apache Flink` · `ClickHouse` · `FastAPI` · `React` · `Docker` · `Real-time Analytics` · `OLAP`

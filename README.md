# StreamPulse

Real-time e-commerce analytics pipeline built with **Kafka**, a stream processor (Flink-style windowing + optional Flink SQL), **ClickHouse**, and a live dashboard.

I built this to practice (and showcase) end-to-end streaming: ingest → windowed compute → OLAP store → query API → UI.

![Architecture](docs/architecture.svg)

> If the diagram does not show in some viewers, open [`docs/architecture.svg`](docs/architecture.svg) directly.

## Design docs

| Document | What it covers |
|---|---|
| [HLD](docs/HLD.md) | System context, containers, data flow, reliability, ADRs |
| [LLD](docs/LLD.md) | Schemas, classes, algorithms, API contracts, sequences |
| [Sequences](docs/SEQUENCES.md) | Mermaid pipeline + fraud decision tree |
| [Interview notes](docs/INTERVIEW_GUIDE.md) | Pitch, talking points, demo checklist |

## What it does

- Publishes realistic clickstream / purchase events to Kafka
- Computes **1-minute tumbling metrics**, **session windows**, and **fraud alerts**
- Writes everything into ClickHouse (MergeTree, MVs, TTL)
- Serves a FastAPI layer + React dashboard that refreshes every few seconds

| Area | Details |
|---|---|
| Streaming | Kafka topics, `user_id` partitioning, consumer groups |
| Processing | Tumbling + session windows, late-data cutoff, DLQ |
| Fraud rules | High-value, purchase velocity, geo anomaly |
| Storage | ClickHouse MergeTree / ReplacingMergeTree + materialized views |
| Serving | FastAPI + React live UI |
| Ops | Docker Compose; Flink JobManager on `:8081` |

## Architecture

```text
┌────────────┐   raw events    ┌─────────────┐  metrics/sessions/alerts  ┌────────────┐
│  Producer  │ ──────────────► │   Kafka     │ ────────────────────────► │    Sink    │
│ (commerce) │                 │  (KRaft)    │ ◄───────────────┐         │            │
└────────────┘                 └──────┬──────┘                 │         └─────┬──────┘
                                      │                        │               │
                                      ▼                        │               ▼
                               ┌──────────────┐         ┌──────┴──────┐  ┌────────────┐
                               │  Processor   │────────►│ Kafka topics│  │ ClickHouse │
                               │ windows+CEP  │         └─────────────┘  └─────┬──────┘
                               └──────────────┘                                │
                                      ║                                        ▼
                               Flink JM/TM UI                          ┌────────────┐
                               + Flink SQL (opt)                       │ FastAPI    │
                                                                       └─────┬──────┘
                                                                             ▼
                                                                       ┌────────────┐
                                                                       │ Dashboard  │
                                                                       └────────────┘
```

### Topics

| Topic | Purpose |
|---|---|
| `commerce.events.raw` | Clickstream + purchase events |
| `commerce.metrics.minute` | 1-minute tumbling window aggregates |
| `commerce.sessions` | Gap-based closed sessions |
| `commerce.alerts.fraud` | Real-time anomaly alerts |
| `commerce.events.dlq` | Poison / invalid payloads |

## Quick start

Needs Docker Desktop + Compose v2.

```bash
docker compose up --build -d
```

Give it a minute or two, then open:

| Service | URL |
|---|---|
| Dashboard | http://localhost:5173 |
| API docs | http://localhost:8000/docs |
| Flink UI | http://localhost:8081 |
| ClickHouse | http://localhost:8123/play |
| Kafka | `localhost:9092` |

```bash
curl http://localhost:8000/health
curl http://localhost:8000/api/overview

docker exec -it streampulse-clickhouse clickhouse-client \
  --query "SELECT count() FROM streampulse.events_raw"
```

```bash
docker compose down
```

## Optional Flink SQL

Default path uses the Python processor (same windowing / fraud ideas; easier to run on Windows). Flink JobManager still starts with the stack.

```bash
# Git Bash / WSL
bash scripts/download-flink-connectors.sh
docker compose --profile flink-sql up flink-sql-client
```

See [`flink-jobs/sql/pipeline.sql`](flink-jobs/sql/pipeline.sql).

## Layout

```text
producer/       event generator
processor/      tumbling + session windows + fraud rules
sink/           Kafka → ClickHouse
api/            FastAPI
dashboard/      React UI
clickhouse/     schema + MVs
flink-jobs/     optional Flink SQL
docs/           HLD / LLD / interview notes
```

## What I focused on

- End-to-end streaming with clear stage boundaries
- Tumbling windows for per-minute revenue/volume and session windows for conversion
- Fraud rules (velocity, high-value, geo mismatch) + DLQ for bad events
- ClickHouse modeling: partitions, TTL, ReplacingMergeTree, materialized views
- One-command Docker demo people can actually run

## Local API / UI only

```bash
cd api && pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000

cd dashboard && npm install && npm run dev
```

Point them at Kafka/ClickHouse from Compose.

## Config

| Env var | Default | Meaning |
|---|---|---|
| `EVENTS_PER_SECOND` | `40` | Producer rate |
| `FRAUD_RATE` | `0.02` | Injected fraud rate |
| `WINDOW_SECONDS` | `60` | Tumbling window |
| `SESSION_GAP_SECONDS` | `90` | Session inactivity gap |

## License

MIT

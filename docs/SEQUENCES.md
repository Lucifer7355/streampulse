# StreamPulse — Sequence & Component Cheatsheet

Quick visual reference for portfolio / whiteboard.

## End-to-end pipeline

```mermaid
flowchart LR
  P[Producer] --> K[Kafka raw]
  K --> R[Processor]
  R -->|alerts| KA[Kafka alerts]
  R -->|metrics| KM[Kafka metrics]
  R -->|sessions| KS[Kafka sessions]
  R -->|bad msgs| KD[Kafka DLQ]
  K --> S[Sink]
  KA --> S
  KM --> S
  KS --> S
  KD --> S
  S --> CH[(ClickHouse)]
  CH --> API[FastAPI]
  API --> UI[Dashboard]
  F[Flink JM/TM] -.->|optional SQL| K
```

## Component ownership

```mermaid
flowchart TB
  subgraph Ingest
    Producer
  end
  subgraph Bus
    Kafka
  end
  subgraph Compute
    Processor
    Flink
  end
  subgraph Store
    Sink
    ClickHouse
  end
  subgraph Serve
    API
    Dashboard
  end
  Producer --> Kafka
  Kafka --> Processor
  Processor --> Kafka
  Kafka --> Sink
  Sink --> ClickHouse
  ClickHouse --> API
  API --> Dashboard
  Flink -.-> Kafka
```

## Fraud decision tree

```mermaid
flowchart TD
  E[Incoming event] --> F{is_fraud_signal?}
  F -->|yes| A1[Alert: injected]
  F --> P{purchase?}
  P -->|yes| H{amount >= 2500?}
  H -->|yes| A2[Alert: high_value]
  H --> V{>=4 purchases / 60s?}
  V -->|yes| A3[Alert: velocity]
  P --> G{multi-country session on checkout/purchase?}
  G -->|yes| A4[Alert: geo_anomaly]
```

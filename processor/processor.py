"""
StreamPulse stream processor
----------------------------
Kafka → windowed aggregations / sessions / fraud alerts → Kafka

Implements the same operators you would write in Flink DataStream / Flink SQL:
  - Keyed tumbling windows (1 minute metrics)
  - Session windows (gap-based)
  - CEP-style fraud rules
  - Dead-letter queue for poison messages

Flink JobManager UI still runs on :8081 for cluster topology demos.
Equivalent Flink SQL lives in flink-jobs/sql/pipeline.sql.
"""

from __future__ import annotations

import json
import os
import signal
import time
from datetime import datetime, timezone
from typing import Any

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable

from fraud import FraudDetector
from windowing import SessionWindowManager, TumblingWindowAggregator, parse_event_time

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "commerce.events.raw")
METRICS_TOPIC = os.getenv("METRICS_TOPIC", "commerce.metrics.minute")
SESSIONS_TOPIC = os.getenv("SESSIONS_TOPIC", "commerce.sessions")
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "commerce.alerts.fraud")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "commerce.events.dlq")
WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "60"))
SESSION_GAP_SECONDS = int(os.getenv("SESSION_GAP_SECONDS", "300"))

_running = True


def _stop(*_: Any) -> None:
    global _running
    _running = False


def wait_producer() -> KafkaProducer:
    while True:
        try:
            p = KafkaProducer(
                bootstrap_servers=BOOTSTRAP.split(","),
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
                acks="all",
                retries=5,
            )
            print(f"[processor] producer connected to {BOOTSTRAP}", flush=True)
            return p
        except NoBrokersAvailable:
            print("[processor] Kafka not ready for producer, retrying...", flush=True)
            time.sleep(3)


def wait_consumer() -> KafkaConsumer:
    while True:
        try:
            c = KafkaConsumer(
                RAW_TOPIC,
                bootstrap_servers=BOOTSTRAP.split(","),
                group_id="streampulse-processor",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
            print(f"[processor] consuming {RAW_TOPIC}", flush=True)
            return c
        except Exception as exc:  # noqa: BLE001
            print(f"[processor] consumer wait: {exc}", flush=True)
            time.sleep(3)


def mutate_metric(bucket: dict[str, Any], event: dict[str, Any]) -> None:
    bucket.setdefault("event_count", 0)
    bucket.setdefault("users", set())
    bucket.setdefault("revenue", 0.0)
    bucket.setdefault("price_sum", 0.0)
    bucket["event_count"] += 1
    bucket["users"].add(event["user_id"])
    price = float(event.get("price", 0)) * int(event.get("quantity", 1))
    bucket["price_sum"] += float(event.get("price", 0))
    if event.get("event_type") == "purchase":
        bucket["revenue"] += price


def emit_metrics(producer: KafkaProducer, ready: list) -> int:
    count = 0
    for key, start, end, agg in ready:
        event_type, category, country = key
        users = agg.get("users", set())
        event_count = int(agg.get("event_count", 0))
        payload = {
            "window_start": start.isoformat(),
            "window_end": end.isoformat(),
            "event_type": event_type,
            "category": category,
            "country": country,
            "event_count": event_count,
            "unique_users": len(users),
            "revenue": round(float(agg.get("revenue", 0.0)), 2),
            "avg_price": round(float(agg.get("price_sum", 0.0)) / event_count, 2) if event_count else 0.0,
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
        producer.send(METRICS_TOPIC, value=payload)
        count += 1
    return count


def emit_sessions(producer: KafkaProducer, closed: list) -> int:
    count = 0
    for state in closed:
        events = state.events
        purchases = [e for e in events if e.get("event_type") == "purchase"]
        revenue = sum(float(e.get("price", 0)) * int(e.get("quantity", 1)) for e in purchases)
        duration = max(0, int((state.session_end - state.session_start).total_seconds()))
        payload = {
            "session_id": events[0]["session_id"],
            "user_id": state.user_id,
            "session_start": state.session_start.isoformat(),
            "session_end": state.session_end.isoformat(),
            "duration_sec": duration,
            "event_count": len(events),
            "page_views": sum(1 for e in events if e.get("event_type") == "page_view"),
            "add_to_carts": sum(1 for e in events if e.get("event_type") == "add_to_cart"),
            "purchases": len(purchases),
            "revenue": round(revenue, 2),
            "country": state.country,
            "device": state.device,
            "converted": 1 if purchases else 0,
            "computed_at": datetime.now(timezone.utc).isoformat(),
        }
        producer.send(SESSIONS_TOPIC, value=payload)
        count += 1
    return count


def send_dlq(producer: KafkaProducer, raw: Any, error: str) -> None:
    producer.send(
        DLQ_TOPIC,
        value={
            "received_at": datetime.now(timezone.utc).isoformat(),
            "topic": RAW_TOPIC,
            "raw_payload": raw if isinstance(raw, str) else json.dumps(raw, default=str),
            "error_message": error,
        },
    )


def main() -> None:
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    producer = wait_producer()
    consumer = wait_consumer()
    metrics = TumblingWindowAggregator(size_sec=WINDOW_SECONDS, allowed_lateness_sec=15)
    sessions = SessionWindowManager(gap_sec=SESSION_GAP_SECONDS)
    fraud = FraudDetector()

    processed = 0
    last_emit = time.time()
    print(
        f"[processor] windows={WINDOW_SECONDS}s sessions_gap={SESSION_GAP_SECONDS}s",
        flush=True,
    )

    while _running:
        for msg in consumer:
            if not _running:
                break
            try:
                event = msg.value
                # Basic schema validation
                for required in ("event_id", "event_time", "event_type", "user_id", "session_id"):
                    if required not in event:
                        raise ValueError(f"missing field: {required}")

                parse_event_time(event["event_time"])  # validate timestamp
                key = (
                    event["event_type"],
                    event.get("category", "unknown"),
                    event.get("country", "UNK"),
                )
                metrics.add(key, parse_event_time(event["event_time"]), lambda b, e=event: mutate_metric(b, e))
                sessions.add(event)

                for alert in fraud.evaluate(event):
                    producer.send(ALERTS_TOPIC, value=alert)

                processed += 1
            except Exception as exc:  # noqa: BLE001
                send_dlq(producer, getattr(msg, "value", str(msg)), str(exc))
                print(f"[processor] DLQ: {exc}", flush=True)

            # Emit on a timer even when the consumer never idles
            if time.time() - last_emit >= 2.0:
                emitted_m = emit_metrics(producer, metrics.emit_ready())
                emitted_s = emit_sessions(producer, sessions.close_expired())
                producer.flush()
                last_emit = time.time()
                if emitted_m or emitted_s or processed % 200 < 40:
                    print(
                        f"[processor] processed={processed} metrics_emitted={emitted_m} sessions_closed={emitted_s}",
                        flush=True,
                    )

        # Consumer timed out (idle) — still flush windows
        emitted_m = emit_metrics(producer, metrics.emit_ready())
        emitted_s = emit_sessions(producer, sessions.close_expired())
        if emitted_m or emitted_s:
            producer.flush()
            print(
                f"[processor] idle flush processed={processed} metrics_emitted={emitted_m} sessions_closed={emitted_s}",
                flush=True,
            )

    producer.flush()
    consumer.close()
    print("[processor] shutdown complete", flush=True)


if __name__ == "__main__":
    main()

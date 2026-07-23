"""
Kafka → ClickHouse sink
Batches JSON events into ClickHouse HTTP interface for high ingest throughput.
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime
from typing import Any
from urllib.parse import quote

import requests
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
CH_HOST = os.getenv("CLICKHOUSE_HOST", "localhost")
CH_PORT = os.getenv("CLICKHOUSE_PORT", "8123")
CH_DB = os.getenv("CLICKHOUSE_DB", "streampulse")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))
FLUSH_SEC = float(os.getenv("FLUSH_SEC", "2"))

TOPIC_TABLE = {
    "commerce.events.raw": "events_raw",
    "commerce.metrics.minute": "metrics_minute",
    "commerce.sessions": "sessions",
    "commerce.alerts.fraud": "fraud_alerts",
    "commerce.events.dlq": "events_dlq",
}


def ch_url(query: str) -> str:
    return f"http://{CH_HOST}:{CH_PORT}/?database={quote(CH_DB)}&query={quote(query)}"


def wait_clickhouse() -> None:
    while True:
        try:
            r = requests.get(f"http://{CH_HOST}:{CH_PORT}/ping", timeout=3)
            if r.status_code == 200:
                print("[sink] ClickHouse ready", flush=True)
                return
        except requests.RequestException:
            pass
        print("[sink] waiting for ClickHouse...", flush=True)
        time.sleep(3)


def wait_consumer() -> KafkaConsumer:
    while True:
        try:
            c = KafkaConsumer(
                *TOPIC_TABLE.keys(),
                bootstrap_servers=BOOTSTRAP.split(","),
                group_id="streampulse-clickhouse-sink",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda b: json.loads(b.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
            print("[sink] Kafka consumer ready", flush=True)
            return c
        except NoBrokersAvailable:
            print("[sink] waiting for Kafka...", flush=True)
            time.sleep(3)


def to_ch_datetime(value: str | None) -> str:
    if not value:
        return datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    cleaned = value.replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(cleaned)
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    except ValueError:
        return datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def normalize_row(topic: str, event: dict[str, Any]) -> dict[str, Any]:
    if topic == "commerce.events.raw":
        return {
            "event_id": event["event_id"],
            "event_time": to_ch_datetime(event.get("event_time")),
            "event_type": event.get("event_type", ""),
            "user_id": event.get("user_id", ""),
            "session_id": event.get("session_id", ""),
            "product_id": event.get("product_id", ""),
            "category": event.get("category", ""),
            "price": float(event.get("price", 0)),
            "quantity": int(event.get("quantity", 0)),
            "currency": event.get("currency", "USD"),
            "country": event.get("country", ""),
            "device": event.get("device", ""),
            "payment_method": event.get("payment_method", ""),
            "is_fraud_signal": int(event.get("is_fraud_signal", 0)),
            "metadata": event.get("metadata", "{}")
            if isinstance(event.get("metadata"), str)
            else json.dumps(event.get("metadata") or {}),
        }
    if topic == "commerce.metrics.minute":
        return {
            "window_start": to_ch_datetime(event.get("window_start")),
            "window_end": to_ch_datetime(event.get("window_end")),
            "event_type": event.get("event_type", ""),
            "category": event.get("category", ""),
            "country": event.get("country", ""),
            "event_count": int(event.get("event_count", 0)),
            "unique_users": int(event.get("unique_users", 0)),
            "revenue": float(event.get("revenue", 0)),
            "avg_price": float(event.get("avg_price", 0)),
            "computed_at": to_ch_datetime(event.get("computed_at")),
        }
    if topic == "commerce.sessions":
        return {
            "session_id": event.get("session_id", ""),
            "user_id": event.get("user_id", ""),
            "session_start": to_ch_datetime(event.get("session_start")),
            "session_end": to_ch_datetime(event.get("session_end")),
            "duration_sec": int(event.get("duration_sec", 0)),
            "event_count": int(event.get("event_count", 0)),
            "page_views": int(event.get("page_views", 0)),
            "add_to_carts": int(event.get("add_to_carts", 0)),
            "purchases": int(event.get("purchases", 0)),
            "revenue": float(event.get("revenue", 0)),
            "country": event.get("country", ""),
            "device": event.get("device", ""),
            "converted": int(event.get("converted", 0)),
            "computed_at": to_ch_datetime(event.get("computed_at")),
        }
    if topic == "commerce.alerts.fraud":
        return {
            "alert_id": event.get("alert_id"),
            "alert_time": to_ch_datetime(event.get("alert_time")),
            "user_id": event.get("user_id", ""),
            "session_id": event.get("session_id", ""),
            "alert_type": event.get("alert_type", ""),
            "severity": event.get("severity", ""),
            "score": float(event.get("score", 0)),
            "reason": event.get("reason", ""),
            "event_id": event.get("event_id"),
            "country": event.get("country", ""),
            "amount": float(event.get("amount", 0)),
            "computed_at": to_ch_datetime(event.get("computed_at")),
        }
    # dlq
    return {
        "received_at": to_ch_datetime(event.get("received_at")),
        "topic": event.get("topic", ""),
        "raw_payload": event.get("raw_payload", ""),
        "error_message": event.get("error_message", ""),
    }


def flush_batch(table: str, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    query = f"INSERT INTO {table} FORMAT JSONEachRow"
    payload = "\n".join(json.dumps(r, default=str) for r in rows)
    for attempt in range(5):
        try:
            resp = requests.post(ch_url(query), data=payload.encode("utf-8"), timeout=30)
            if resp.status_code == 200:
                return
            print(f"[sink] insert failed {table}: {resp.status_code} {resp.text[:300]}", flush=True)
        except requests.RequestException as exc:
            print(f"[sink] insert error {table}: {exc}", flush=True)
        time.sleep(1 + attempt)
    print(f"[sink] giving up on batch for {table} size={len(rows)}", flush=True)


def main() -> None:
    wait_clickhouse()
    consumer = wait_consumer()
    buffers: dict[str, list[dict[str, Any]]] = {t: [] for t in TOPIC_TABLE}
    last_flush = time.time()
    total = 0

    print("[sink] streaming Kafka → ClickHouse", flush=True)
    while True:
        for msg in consumer:
            table = TOPIC_TABLE[msg.topic]
            try:
                buffers[msg.topic].append(normalize_row(msg.topic, msg.value))
                total += 1
            except Exception as exc:  # noqa: BLE001
                print(f"[sink] normalize error: {exc}", flush=True)

            if len(buffers[msg.topic]) >= BATCH_SIZE:
                flush_batch(table, buffers[msg.topic])
                buffers[msg.topic] = []
                last_flush = time.time()

        if time.time() - last_flush >= FLUSH_SEC:
            for topic, rows in buffers.items():
                if rows:
                    flush_batch(TOPIC_TABLE[topic], rows)
                    buffers[topic] = []
            last_flush = time.time()
            if total and total % 500 < BATCH_SIZE:
                print(f"[sink] ingested≈{total} rows", flush=True)


if __name__ == "__main__":
    main()

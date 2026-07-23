"""
StreamPulse event producer
--------------------------
Emits realistic e-commerce clickstream + purchase events to Kafka.
Includes intentional fraud signals so the stream processor can detect anomalies.
"""

from __future__ import annotations

import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("TOPIC", "commerce.events.raw")
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "40"))
FRAUD_RATE = float(os.getenv("FRAUD_RATE", "0.02"))

EVENT_TYPES = [
    ("page_view", 0.55),
    ("add_to_cart", 0.20),
    ("checkout", 0.10),
    ("purchase", 0.12),
    ("refund", 0.03),
]

CATEGORIES = {
    "electronics": (49.0, 1299.0),
    "fashion": (15.0, 350.0),
    "home": (20.0, 800.0),
    "sports": (10.0, 400.0),
    "beauty": (8.0, 180.0),
    "books": (5.0, 60.0),
}

COUNTRIES = ["IN", "US", "GB", "DE", "SG", "AE", "AU", "CA"]
DEVICES = ["ios", "android", "web", "tablet"]
PAYMENTS = ["upi", "card", "wallet", "netbanking", "cod"]

# Sticky sessions / users for realistic sessionization
ACTIVE_SESSIONS: dict[str, dict[str, Any]] = {}


def weighted_choice(pairs: list[tuple[str, float]]) -> str:
    labels, weights = zip(*pairs)
    return random.choices(labels, weights=weights, k=1)[0]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_or_create_session() -> dict[str, Any]:
    # Reuse ~70% of the time to form multi-event sessions
    if ACTIVE_SESSIONS and random.random() < 0.70:
        session_id = random.choice(list(ACTIVE_SESSIONS.keys()))
        session = ACTIVE_SESSIONS[session_id]
        session["last_seen"] = time.time()
        return session

    session = {
        "session_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1, 5000):05d}",
        "country": random.choice(COUNTRIES),
        "device": random.choice(DEVICES),
        "last_seen": time.time(),
    }
    ACTIVE_SESSIONS[session["session_id"]] = session
    return session


def prune_sessions(max_age_sec: float = 300.0) -> None:
    now = time.time()
    stale = [sid for sid, s in ACTIVE_SESSIONS.items() if now - s["last_seen"] > max_age_sec]
    for sid in stale:
        ACTIVE_SESSIONS.pop(sid, None)


def build_event(fraud: bool = False) -> dict[str, Any]:
    session = get_or_create_session()
    event_type = weighted_choice(EVENT_TYPES)
    category = random.choice(list(CATEGORIES.keys()))
    low, high = CATEGORIES[category]
    price = round(random.uniform(low, high), 2)
    quantity = 1 if event_type in {"page_view", "checkout"} else random.randint(1, 3)

    # Fraud patterns: high-value purchase bursts, mismatched geo, card velocity
    is_fraud = fraud or (
        event_type == "purchase"
        and price > high * 0.85
        and random.random() < FRAUD_RATE * 8
    )

    if is_fraud:
        event_type = "purchase"
        price = round(random.uniform(2000, 15000), 2)
        quantity = random.randint(3, 12)
        category = "electronics"

    event = {
        "event_id": str(uuid.uuid4()),
        "event_time": utc_now_iso(),
        "event_type": event_type,
        "user_id": session["user_id"],
        "session_id": session["session_id"],
        "product_id": f"sku_{category[:3]}_{random.randint(1000, 9999)}",
        "category": category,
        "price": price,
        "quantity": quantity,
        "currency": "USD",
        "country": "XX" if is_fraud and random.random() < 0.5 else session["country"],
        "device": session["device"],
        "payment_method": random.choice(PAYMENTS) if event_type in {"purchase", "checkout", "refund"} else "",
        "is_fraud_signal": 1 if is_fraud else 0,
        "metadata": json.dumps(
            {
                "campaign": random.choice(["organic", "paid_search", "social", "email", "affiliate"]),
                "fraud_injected": is_fraud,
            }
        ),
    }
    return event


def create_producer() -> KafkaProducer:
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP.split(","),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=5,
                linger_ms=20,
            )
            print(f"[producer] connected to {BOOTSTRAP}", flush=True)
            return producer
        except NoBrokersAvailable:
            print("[producer] Kafka not ready, retrying in 3s...", flush=True)
            time.sleep(3)


def main() -> None:
    producer = create_producer()
    interval = 1.0 / max(EVENTS_PER_SECOND, 0.1)
    sent = 0
    print(
        f"[producer] emitting ~{EVENTS_PER_SECOND} events/sec to {TOPIC} (fraud_rate={FRAUD_RATE})",
        flush=True,
    )

    while True:
        prune_sessions()
        force_fraud = random.random() < FRAUD_RATE
        event = build_event(fraud=force_fraud)
        producer.send(TOPIC, key=event["user_id"], value=event)
        sent += 1
        if sent % 100 == 0:
            producer.flush()
            print(f"[producer] sent={sent} active_sessions={len(ACTIVE_SESSIONS)}", flush=True)
        time.sleep(interval)


if __name__ == "__main__":
    main()

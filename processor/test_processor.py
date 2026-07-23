"""Unit tests for windowing + fraud (no Kafka required)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from fraud import FraudDetector
from windowing import SessionWindowManager, TumblingWindowAggregator, floor_window


def test_floor_window_aligns() -> None:
    ts = datetime(2026, 7, 23, 12, 34, 56, tzinfo=timezone.utc)
    assert floor_window(ts, 60) == datetime(2026, 7, 23, 12, 34, 0, tzinfo=timezone.utc)


def test_tumbling_window_emits_after_lateness() -> None:
    agg = TumblingWindowAggregator(size_sec=60, allowed_lateness_sec=0)
    start = floor_window(datetime.now(timezone.utc) - timedelta(seconds=90), 60)

    def mutate(bucket: dict) -> None:
        bucket["event_count"] = bucket.get("event_count", 0) + 1

    # Manually seed a closed-ready window
    agg.windows[(("purchase", "electronics", "IN"), start)] = {"event_count": 3, "users": {"u1"}, "revenue": 10.0, "price_sum": 10.0}
    ready = agg.emit_ready()
    assert len(ready) == 1
    assert ready[0][3]["event_count"] == 3


def test_session_gap_closes() -> None:
    mgr = SessionWindowManager(gap_sec=30)
    t0 = datetime.now(timezone.utc) - timedelta(seconds=120)
    event = {
        "session_id": "s1",
        "user_id": "u1",
        "event_time": t0.isoformat(),
        "event_type": "page_view",
        "country": "IN",
        "device": "web",
    }
    mgr.add(event)
    closed = mgr.close_expired()
    assert len(closed) == 1
    assert closed[0].user_id == "u1"


def test_fraud_high_value() -> None:
    det = FraudDetector(high_value_threshold=1000)
    alerts = det.evaluate(
        {
            "event_id": "e1",
            "event_time": datetime.now(timezone.utc).isoformat(),
            "event_type": "purchase",
            "user_id": "u1",
            "session_id": "s1",
            "price": 2000,
            "quantity": 1,
            "country": "IN",
            "is_fraud_signal": 0,
        }
    )
    assert any(a["alert_type"] == "high_value_purchase" for a in alerts)

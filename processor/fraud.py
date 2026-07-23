"""
Real-time fraud / anomaly rules.

Rules (portfolio talking points):
  1. High-value purchase over threshold
  2. Velocity: >N purchases by same user in a short window
  3. Geo anomaly: country flip inside an active session
  4. Explicit producer fraud flag (is_fraud_signal)
"""

from __future__ import annotations

import uuid
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from windowing import parse_event_time


@dataclass
class FraudDetector:
    high_value_threshold: float = 2500.0
    velocity_limit: int = 4
    velocity_window_sec: int = 60
    _purchase_times: dict[str, deque[float]] = field(default_factory=lambda: defaultdict(deque))
    _session_countries: dict[str, set[str]] = field(default_factory=lambda: defaultdict(set))

    def evaluate(self, event: dict[str, Any]) -> list[dict[str, Any]]:
        alerts: list[dict[str, Any]] = []
        et = parse_event_time(event["event_time"])
        now_ts = et.timestamp()
        user_id = event["user_id"]
        session_id = event["session_id"]
        amount = float(event.get("price", 0)) * int(event.get("quantity", 1))

        if event.get("is_fraud_signal") == 1:
            alerts.append(self._alert(event, "injected_fraud_flag", "high", 0.95, "Producer fraud signal set"))

        if event.get("event_type") == "purchase" and amount >= self.high_value_threshold:
            score = min(0.99, amount / (self.high_value_threshold * 4))
            alerts.append(
                self._alert(
                    event,
                    "high_value_purchase",
                    "high" if amount >= self.high_value_threshold * 2 else "medium",
                    score,
                    f"Purchase amount ${amount:.2f} exceeds threshold ${self.high_value_threshold:.2f}",
                )
            )

        if event.get("event_type") == "purchase":
            q = self._purchase_times[user_id]
            q.append(now_ts)
            while q and now_ts - q[0] > self.velocity_window_sec:
                q.popleft()
            if len(q) >= self.velocity_limit:
                alerts.append(
                    self._alert(
                        event,
                        "purchase_velocity",
                        "critical",
                        0.9,
                        f"{len(q)} purchases within {self.velocity_window_sec}s",
                    )
                )

        country = event.get("country") or ""
        if country:
            seen = self._session_countries[session_id]
            seen.add(country)
            if len(seen) >= 2 and event.get("event_type") in {"purchase", "checkout"}:
                alerts.append(
                    self._alert(
                        event,
                        "geo_anomaly",
                        "medium",
                        0.7,
                        f"Multiple countries in session: {sorted(seen)}",
                    )
                )

        return alerts

    def _alert(
        self,
        event: dict[str, Any],
        alert_type: str,
        severity: str,
        score: float,
        reason: str,
    ) -> dict[str, Any]:
        return {
            "alert_id": str(uuid.uuid4()),
            "alert_time": datetime.now(timezone.utc).isoformat(),
            "user_id": event["user_id"],
            "session_id": event["session_id"],
            "alert_type": alert_type,
            "severity": severity,
            "score": round(score, 4),
            "reason": reason,
            "event_id": event["event_id"],
            "country": event.get("country", ""),
            "amount": float(event.get("price", 0)) * int(event.get("quantity", 1)),
        }

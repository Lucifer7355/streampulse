"""
Tumbling-window and session-window primitives.

Mirrors Flink concepts:
  - TumblingProcessingTimeWindows.of(Time.seconds(N))
  - EventTimeSessionWindows.withGap(Time.seconds(G))
  - Watermark-style lateness via allowed_lateness_sec
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Generic, Hashable, Iterable, TypeVar

K = TypeVar("K", bound=Hashable)
T = TypeVar("T")


def parse_event_time(value: str | datetime) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    # Support both Z and +00:00
    cleaned = value.replace("Z", "+00:00")
    return datetime.fromisoformat(cleaned).astimezone(timezone.utc)


def floor_window(ts: datetime, size_sec: int) -> datetime:
    epoch = int(ts.timestamp())
    start = epoch - (epoch % size_sec)
    return datetime.fromtimestamp(start, tz=timezone.utc)


@dataclass
class TumblingWindowAggregator(Generic[K]):
    """In-memory tumbling window keyed aggregator (Flink-style)."""

    size_sec: int
    allowed_lateness_sec: int = 10
    windows: dict[tuple[K, datetime], dict[str, Any]] = field(default_factory=dict)
    _closed: set[tuple[K, datetime]] = field(default_factory=set)

    def add(
        self,
        key: K,
        event_time: datetime,
        mutate: Callable[[dict[str, Any]], None],
    ) -> None:
        start = floor_window(event_time, self.size_sec)
        watermark_cutoff = datetime.now(timezone.utc).timestamp() - (
            self.size_sec + self.allowed_lateness_sec
        )
        if start.timestamp() < watermark_cutoff:
            return  # late beyond allowed lateness — drop (would go to side output in Flink)
        bucket = self.windows.setdefault((key, start), {})
        mutate(bucket)

    def emit_ready(self) -> list[tuple[K, datetime, datetime, dict[str, Any]]]:
        now = datetime.now(timezone.utc).timestamp()
        ready: list[tuple[K, datetime, datetime, dict[str, Any]]] = []
        for (key, start), agg in list(self.windows.items()):
            end_ts = start.timestamp() + self.size_sec
            if now >= end_ts + self.allowed_lateness_sec and (key, start) not in self._closed:
                end = datetime.fromtimestamp(end_ts, tz=timezone.utc)
                ready.append((key, start, end, agg))
                self._closed.add((key, start))
                self.windows.pop((key, start), None)
        return ready


@dataclass
class SessionState:
    user_id: str
    session_start: datetime
    session_end: datetime
    events: list[dict[str, Any]] = field(default_factory=list)
    country: str = ""
    device: str = ""


@dataclass
class SessionWindowManager:
    """Gap-based session windows (Flink EventTimeSessionWindows)."""

    gap_sec: int
    sessions: dict[str, SessionState] = field(default_factory=dict)

    def add(self, event: dict[str, Any]) -> None:
        sid = event["session_id"]
        et = parse_event_time(event["event_time"])
        state = self.sessions.get(sid)
        if state is None:
            self.sessions[sid] = SessionState(
                user_id=event["user_id"],
                session_start=et,
                session_end=et,
                events=[event],
                country=event.get("country", ""),
                device=event.get("device", ""),
            )
            return
        state.events.append(event)
        state.session_end = max(state.session_end, et)
        state.session_start = min(state.session_start, et)
        state.country = event.get("country") or state.country
        state.device = event.get("device") or state.device

    def close_expired(self, now: datetime | None = None) -> list[SessionState]:
        now = now or datetime.now(timezone.utc)
        closed: list[SessionState] = []
        for sid, state in list(self.sessions.items()):
            if (now - state.session_end).total_seconds() >= self.gap_sec:
                closed.append(state)
                self.sessions.pop(sid, None)
        return closed


def count_by_type(events: Iterable[dict[str, Any]], event_type: str) -> int:
    return sum(1 for e in events if e.get("event_type") == event_type)

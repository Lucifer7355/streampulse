from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware

from app.clickhouse import ch
from app.config import get_settings

settings = get_settings()

app = FastAPI(
    title="StreamPulse API",
    description="Real-time analytics query layer over ClickHouse",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.origins or ["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health() -> dict[str, str]:
    try:
        await ch.query("SELECT 1 AS ok")
        return {"status": "ok", "clickhouse": "up"}
    except Exception as exc:  # noqa: BLE001
        return {"status": "degraded", "clickhouse": str(exc)}


@app.get("/api/overview")
async def overview(minutes: int = Query(30, ge=5, le=1440)) -> dict[str, Any]:
    rows = await ch.query(
        f"""
        SELECT
            count() AS events,
            uniqExact(user_id) AS users,
            countIf(event_type = 'purchase') AS purchases,
            round(sumIf(price * quantity, event_type = 'purchase'), 2) AS revenue,
            countIf(event_type = 'page_view') AS page_views,
            countIf(event_type = 'add_to_cart') AS add_to_carts
        FROM events_raw
        WHERE event_time >= now() - INTERVAL {minutes} MINUTE
        """
    )
    alerts = await ch.query(
        f"""
        SELECT count() AS alerts, countIf(severity IN ('high','critical')) AS critical_alerts
        FROM fraud_alerts
        WHERE alert_time >= now() - INTERVAL {minutes} MINUTE
        """
    )
    sessions = await ch.query(
        f"""
        SELECT
            count() AS sessions,
            round(avg(duration_sec), 1) AS avg_duration_sec,
            round(avg(converted) * 100, 2) AS conversion_rate_pct
        FROM sessions
        WHERE session_start >= now() - INTERVAL {minutes} MINUTE
        """
    )
    stats = rows[0] if rows else {}
    alert_stats = alerts[0] if alerts else {}
    session_stats = sessions[0] if sessions else {}
    return {
        "window_minutes": minutes,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        **stats,
        **alert_stats,
        **session_stats,
    }


@app.get("/api/timeseries/revenue")
async def revenue_timeseries(minutes: int = Query(60, ge=5, le=1440)) -> list[dict[str, Any]]:
    return await ch.query(
        f"""
        SELECT
            toStartOfMinute(event_time) AS minute,
            round(sumIf(price * quantity, event_type = 'purchase'), 2) AS revenue,
            countIf(event_type = 'purchase') AS purchases,
            count() AS events
        FROM events_raw
        WHERE event_time >= now() - INTERVAL {minutes} MINUTE
        GROUP BY minute
        ORDER BY minute
        """
    )


@app.get("/api/funnel")
async def funnel(minutes: int = Query(60, ge=5, le=1440)) -> list[dict[str, Any]]:
    rows = await ch.query(
        f"""
        SELECT
            countIf(event_type = 'page_view') AS page_views,
            countIf(event_type = 'add_to_cart') AS add_to_carts,
            countIf(event_type = 'checkout') AS checkouts,
            countIf(event_type = 'purchase') AS purchases
        FROM events_raw
        WHERE event_time >= now() - INTERVAL {minutes} MINUTE
        """
    )
    if not rows:
        return []
    r = rows[0]
    return [
        {"stage": "Page View", "count": int(r["page_views"])},
        {"stage": "Add to Cart", "count": int(r["add_to_carts"])},
        {"stage": "Checkout", "count": int(r["checkouts"])},
        {"stage": "Purchase", "count": int(r["purchases"])},
    ]


@app.get("/api/categories")
async def categories(minutes: int = Query(60, ge=5, le=1440)) -> list[dict[str, Any]]:
    return await ch.query(
        f"""
        SELECT
            category,
            countIf(event_type = 'purchase') AS purchases,
            round(sumIf(price * quantity, event_type = 'purchase'), 2) AS revenue,
            uniqExact(user_id) AS users
        FROM events_raw
        WHERE event_time >= now() - INTERVAL {minutes} MINUTE
        GROUP BY category
        ORDER BY revenue DESC
        """
    )


@app.get("/api/countries")
async def countries(minutes: int = Query(60, ge=5, le=1440)) -> list[dict[str, Any]]:
    return await ch.query(
        f"""
        SELECT
            country,
            count() AS events,
            countIf(event_type = 'purchase') AS purchases,
            round(sumIf(price * quantity, event_type = 'purchase'), 2) AS revenue
        FROM events_raw
        WHERE event_time >= now() - INTERVAL {minutes} MINUTE
        GROUP BY country
        ORDER BY events DESC
        LIMIT 12
        """
    )


@app.get("/api/alerts")
async def alerts(limit: int = Query(50, ge=1, le=200)) -> list[dict[str, Any]]:
    return await ch.query(
        f"""
        SELECT
            alert_id,
            alert_time,
            user_id,
            session_id,
            alert_type,
            severity,
            score,
            reason,
            country,
            amount
        FROM fraud_alerts
        ORDER BY alert_time DESC
        LIMIT {limit}
        """
    )


@app.get("/api/sessions/recent")
async def recent_sessions(limit: int = Query(30, ge=1, le=100)) -> list[dict[str, Any]]:
    return await ch.query(
        f"""
        SELECT
            session_id,
            user_id,
            session_start,
            session_end,
            duration_sec,
            event_count,
            page_views,
            add_to_carts,
            purchases,
            revenue,
            country,
            device,
            converted
        FROM sessions
        ORDER BY session_end DESC
        LIMIT {limit}
        """
    )


@app.get("/api/metrics/windows")
async def metric_windows(limit: int = Query(40, ge=1, le=200)) -> list[dict[str, Any]]:
    return await ch.query(
        f"""
        SELECT
            window_start,
            window_end,
            event_type,
            category,
            country,
            event_count,
            unique_users,
            revenue,
            avg_price
        FROM metrics_minute
        ORDER BY window_start DESC
        LIMIT {limit}
        """
    )

from __future__ import annotations

from typing import Any

import httpx

from app.config import get_settings


class ClickHouseClient:
    def __init__(self) -> None:
        self.settings = get_settings()

    async def query(self, sql: str) -> list[dict[str, Any]]:
        params = {
            "database": self.settings.clickhouse_db,
            "query": f"{sql} FORMAT JSON",
        }
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await client.get(self.settings.clickhouse_base, params=params)
            resp.raise_for_status()
            payload = resp.json()
            return payload.get("data", [])

    async def query_value(self, sql: str) -> Any:
        rows = await self.query(sql)
        if not rows:
            return None
        return next(iter(rows[0].values()))


ch = ClickHouseClient()

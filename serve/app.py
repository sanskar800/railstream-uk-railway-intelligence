"""RailStream API (task 12a.2): read-only JSON over the lakehouse. Docs at /api/docs.

    uvicorn serve.app:app --host 0.0.0.0 --port 8090

Health: /api/health answers without touching the lake (is the process alive?); /api/ready runs
one small query (can it read gold, and how fresh is gold?). Gold endpoints follow in 12a.4.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

from serve.cache import TTLCache

UNOFFICIAL = (
    "Unofficial; built on open data. Not affiliated with Network Rail or any train operator."
)


def create_app(lake=None, cache_ttl_s: float | None = None) -> FastAPI:
    """`lake` is injected in tests; in production it is created at startup."""
    state = {"lake": lake}
    cache = TTLCache(
        cache_ttl_s if cache_ttl_s is not None else float(os.environ.get("API_CACHE_TTL_S", "300"))
    )

    @asynccontextmanager
    async def lifespan(_app):
        if state["lake"] is None:
            from serve.lake import Lake

            state["lake"] = Lake()
        yield

    app = FastAPI(
        title="RailStream API",
        description="Read-only data on GB train punctuality and delay. " + UNOFFICIAL,
        version="1.0",
        docs_url="/api/docs",
        openapi_url="/api/openapi.json",
        redoc_url=None,
        lifespan=lifespan,
    )

    def lake_query(sql: str, params: list | None = None) -> list[dict]:
        try:
            return state["lake"].query(sql, params)
        except Exception as exc:  # never leak internals (paths, keys) to a public caller
            raise HTTPException(status_code=503, detail="The data store is unavailable.") from exc

    @app.get("/api/health", tags=["meta"])
    def health() -> dict:
        return {"status": "ok"}

    @app.get("/api/ready", tags=["meta"])
    def ready() -> dict:
        def freshness():
            rows = lake_query(
                "SELECT max(latest_received_at) AS gold_latest_received_at, "
                "max(local_date) AS gold_latest_day FROM lake.gold.punctuality_hourly"
            )
            return {"status": "ready", **rows[0]}

        return cache.get(("ready",), freshness)

    app.state.cache = cache
    return app


app = create_app()

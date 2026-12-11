"""RailStream API (task 12a.2): read-only JSON over the lakehouse. Docs at /api/docs.

    uvicorn serve.app:app --host 0.0.0.0 --port 8090

Health: /api/health answers without touching the lake (is the process alive?); /api/ready runs
one small query (can it read gold, and how fresh is gold?). Gold endpoints (12a.4): days,
pulse, hotspots, incidents, operator rankings, stations; `day` defaults to the latest day in gold.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path as FilePath

from fastapi import FastAPI, HTTPException, Path, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from serve import gold
from serve.cache import TTLCache

UNOFFICIAL = (
    "Unofficial; built on open data. Not affiliated with Network Rail or any train operator."
)


def create_app(lake=None, cache_ttl_s: float | None = None, web_dir: str | None = None) -> FastAPI:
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

    def resolve(day: date | None) -> date:
        return day or cache.get(("latest_day",), lambda: gold.latest_day(lake_query))

    def cached(key: tuple, compute):
        return cache.get(key, compute)

    Day = Query(None, description="UK local date (YYYY-MM-DD); default: the latest day in gold")

    @app.get("/api/days", tags=["gold"], summary="The first and last day with data")
    def days() -> dict:
        return cached(("days",), lambda: gold.days(lake_query))

    @app.get("/api/pulse", tags=["gold"], summary="Headline numbers for one day")
    def pulse(day: date | None = Day) -> dict:
        d = resolve(day)
        return cached(("pulse", d), lambda: gold.pulse(lake_query, d))

    @app.get("/api/hotspots", tags=["gold"], summary="Where delay was created")
    def hotspots(
        day: date | None = Day,
        hour: int | None = Query(
            None, ge=0, le=23, description="UK local hour; default: whole day"
        ),
        limit: int = Query(25, ge=1, le=100),
    ) -> list[dict]:
        d = resolve(day)
        return cached(
            ("hotspots", d, hour, limit), lambda: gold.hotspots(lake_query, d, hour, limit)
        )

    @app.get("/api/incidents", tags=["gold"], summary="Knock-on incident clusters")
    def incidents(day: date | None = Day, limit: int = Query(20, ge=1, le=100)) -> list[dict]:
        d = resolve(day)
        return cached(("incidents", d, limit), lambda: gold.incidents(lake_query, d, limit))

    @app.get("/api/rankings/operators", tags=["gold"], summary="Operators by on-time %")
    def operator_rankings(
        day: date | None = Day,
        days: int = Query(14, ge=1, le=31, description="Days in the trend, ending on `day`"),
        min_arrivals: int = Query(300, ge=0, le=100_000),
    ) -> list[dict]:
        d = resolve(day)
        key = ("operators", d, days, min_arrivals)
        return cached(key, lambda: gold.operator_rankings(lake_query, d, days, min_arrivals))

    @app.get("/api/stations/{code}", tags=["gold"], summary="One location's day (CRS or STANOX)")
    def station(
        code: str = Path(pattern=r"^([A-Za-z]{3}|[0-9]{5})$", description="CRS (BHM) or STANOX"),
        day: date | None = Day,
    ) -> dict:
        d = resolve(day)
        location = cached(("location", code.upper()), lambda: gold.find_location(lake_query, code))
        if location is None:
            raise HTTPException(status_code=404, detail="No such location.")
        return cached(
            ("station", location["stanox"], d), lambda: gold.station(lake_query, location, d)
        )

    # The product frontend (web/, built into the image): static assets, and index.html for every
    # app route (/map, /journeys ...) so the browser's router can take over.
    web = FilePath(web_dir or os.environ.get("API_WEB_DIR", "/app/web"))
    if (web / "index.html").is_file():
        app.mount("/assets", StaticFiles(directory=web / "assets"), name="assets")
        root = web.resolve()

        @app.get("/{path:path}", include_in_schema=False)
        def frontend(path: str):
            if path == "api" or path.startswith("api/"):
                raise HTTPException(
                    status_code=404, detail="Not Found"
                )  # never the app for an API typo
            candidate = (web / path).resolve()
            if path and candidate.is_file() and root in candidate.parents:  # no path traversal
                return FileResponse(candidate)
            return FileResponse(web / "index.html", headers={"Cache-Control": "no-cache"})

    app.state.cache = cache
    return app


app = create_app()

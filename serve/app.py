"""RailStream API (task 12a.2): read-only JSON over the lakehouse. Docs at /api/docs.

    uvicorn serve.app:app --host 0.0.0.0 --port 8090

Health: /api/health answers without touching the lake (is the process alive?); /api/ready runs
one small query (can it read gold, and how fresh is gold?). Gold endpoints (12a.4): days,
pulse, hotspots, incidents, operator rankings, stations; `day` defaults to the latest day in gold.
"""

from __future__ import annotations

import logging
import os
import threading
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path as FilePath
from typing import Annotated, Literal
from zoneinfo import ZoneInfo

from fastapi import FastAPI, HTTPException, Path, Query
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from serve import explorer as data_explorer
from serve import gold, journey, rankings, status
from serve.cache import TTLCache
from serve.ratelimit import RateLimiter

log = logging.getLogger("railstream.api")
if not logging.getLogger("railstream").handlers:  # uvicorn configures only its own loggers
    _handler = logging.StreamHandler()
    _handler.setFormatter(logging.Formatter("%(levelname)s:     %(name)s: %(message)s"))
    logging.getLogger("railstream").addHandler(_handler)
    logging.getLogger("railstream").setLevel(logging.INFO)
# Gold rebuilds the last 3 UK days every 15 minutes (ADR-018); older days no longer change.
REBUILD_WINDOW_DAYS = 3
FINAL_DAY_TTL_S = 6 * 3600
WARM_EVERY_S = 240  # under the 300 s TTL, so the live day's common requests never go cold
SERVING_CHECK_S = 10  # how often the API looks for a new serving copy of gold (ADR-020)
# Cached answers that do not come from gold, kept when a new serving copy arrives: the Explorer
# catalog, the daily checks, and journeys (mostly silver; their 5-minute TTL bounds the rest).
NOT_FROM_GOLD = {"explorer", "journeys", "journey"}
KEEP_STATUS = {("status", "quality"), ("status", "maintenance")}
LOOKUP_TTL_S = 3600  # coordinates and operator names: small tables that rarely change
STATUS_TTL_S = 15  # the status file changes every minute
# Checks and maintenance change once a day; gold's newest event once per build (every 15 min).
STATUS_LAKE_TTL_S = {"quality": 600, "maintenance": 600, "gold_latest": 300}

UNOFFICIAL = (
    "Unofficial; built on open data. Not affiliated with Network Rail or any train operator."
)


def create_app(
    lake=None,
    cache_ttl_s: float | None = None,
    web_dir: str | None = None,
    warm: bool | None = None,
    explorer: tuple | None = None,
    limiter: RateLimiter | None = None,
) -> FastAPI:
    """`lake` and `explorer` (Login, Catalog, sandbox factory) are injected in tests; in
    production they are created from the environment."""
    state = {"lake": lake}
    cache = TTLCache(
        cache_ttl_s if cache_ttl_s is not None else float(os.environ.get("API_CACHE_TTL_S", "300"))
    )

    warm = warm if warm is not None else os.environ.get("API_CACHE_WARM") == "1"
    stop, wake = threading.Event(), threading.Event()

    @asynccontextmanager
    async def lifespan(_app):
        if state["lake"] is None:
            from serve.lake import Lake

            state["lake"] = Lake()
        if warm:
            threading.Thread(target=warm_loop, daemon=True, name="cache-warmer").start()
        if getattr(state["lake"], "serving_dir", None):
            threading.Thread(target=serving_loop, daemon=True, name="serving-watcher").start()
        yield
        stop.set()
        wake.set()

    app = FastAPI(
        title="RailStream API",
        description="Read-only data on GB train punctuality and delay. " + UNOFFICIAL,
        version="1.0",
        docs_url="/api/docs",
        openapi_url="/api/openapi.json",
        redoc_url=None,
        lifespan=lifespan,
    )

    app.add_middleware(GZipMiddleware, minimum_size=1024)  # JSON and the app shrink 3-4x

    limiter = limiter or RateLimiter(
        burst=float(os.environ.get("API_RATE_BURST", "120")),
        per_s=float(os.environ.get("API_RATE_PER_S", "2")),
    )

    @app.middleware("http")
    async def rate_limit(request, call_next):
        """Per client address (ratelimit.py); health checks are exempt."""
        path = request.url.path
        if path.startswith("/api/") and path != "/api/health":
            client = request.client.host if request.client else "unknown"
            wait = limiter.take(client)
            if wait:
                return JSONResponse(
                    {"detail": "Too many requests; please slow down."},
                    status_code=429,
                    headers={"Retry-After": RateLimiter.retry_after(wait)},
                )
        return await call_next(request)

    @app.middleware("http")
    async def cache_headers(request, call_next):
        response = await call_next(request)
        if request.url.path.startswith("/assets/"):  # content-hashed names: safe to keep a year
            response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
        return response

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
                "max(local_date) AS gold_latest_day FROM gold.punctuality_hourly"
            )
            return {"status": "ready", **rows[0]}

        return cache.get(("ready",), freshness)

    def silver_for(d: date) -> str:
        """The nightly journey copy for the days it covers, else Iceberg (ADR-020)."""
        choose = getattr(state["lake"], "silver_for", None)
        return choose(*journey.day_window(d)) if choose else journey.SILVER

    def resolve(day: date | None) -> date:
        return day or cache.get(("latest_day",), lambda: gold.latest_day(lake_query))

    def lookup(name: str):
        """Small, slowly changing tables kept in memory for an hour (no join per request)."""
        load = {"coordinates": gold.coordinates, "operator_names": gold.operator_names}[name]
        return cache.get((name,), lambda: load(lake_query), LOOKUP_TTL_S)

    # One registry for routes and the warmer, so both use the same cache keys.
    compute = {
        "days": lambda: gold.days(lake_query),
        "pulse": lambda d: gold.pulse(lake_query, d),
        "hotspots": lambda d, hour, limit: gold.hotspots(lake_query, d, hour, limit),
        "incidents": lambda d, limit: gold.incidents(lake_query, d, limit),
        "operators": lambda d, n, m: gold.operator_rankings(lake_query, d, n, m),
        "incident": lambda d, stanox, start: gold.incident(
            lake_query, stanox, start, lookup("coordinates"), lookup("operator_names")
        ),
        "rankings": lambda d, kind, n: rankings.rankings(lake_query, kind, d, n),
        "journeys": lambda d, code: journey.search(
            lake_query, d, code, lookup("operator_names"), silver_for(d)
        ),
        "journey": lambda d, train_id: journey.journey(
            lake_query, train_id, d, lookup("coordinates"), lookup("operator_names"), silver_for(d)
        ),
    }

    def ttl_for(args: tuple) -> float | None:
        """Days older than the rebuild window are final: keep them for hours, not minutes."""
        today = datetime.now(ZoneInfo("Europe/London")).date()
        if (
            args
            and isinstance(args[0], date)
            and args[0] < today - timedelta(days=REBUILD_WINDOW_DAYS)
        ):
            return FINAL_DAY_TTL_S
        return None

    def cached(name: str, *args):
        return cache.get((name, *args), lambda: compute[name](*args), ttl_for(args))

    def warm_loop() -> None:
        """Recompute the live day's common requests before they expire (Pulse and Map)."""
        while not stop.is_set():
            try:
                d = cache.refresh(("latest_day",), lambda: gold.latest_day(lake_query))
                keys = [
                    ("days",), ("pulse", d), ("hotspots", d, None, 40), ("hotspots", d, None, 100),
                    ("incidents", d, 5), ("incidents", d, 12), ("operators", d, 14, 300),
                    *[("hotspots", d, h, 100) for h in range(24)],
                    *[("rankings", d, kind, 7) for kind in rankings.SQL],
                ]  # fmt: skip
                # The incidents listed on the map page: their replays are the likeliest clicks.
                for i in cache.get(("incidents", d, 12), lambda d=d: compute["incidents"](d, 12)):
                    keys.append(
                        ("incident", d, i["stanox"], datetime.fromisoformat(i["cluster_start"]))
                    )
                for key in keys:
                    cache.refresh(key, lambda k=key: compute[k[0]](*k[1:]))
                journey.warm(lake_query, d)  # journey searches on the live day
            except Exception:  # the next round tries again; requests still compute on demand
                log.exception("cache warming failed")
            try:  # separately: the status page matters most when the rest is failing
                for name, read in status.LAKE_PARTS.items():
                    cache.refresh(("status", name), lambda r=read: r(state["lake"].query))
            except Exception:
                log.exception("status warming failed")
            wake.wait(WARM_EVERY_S)  # or sooner, when a new serving copy arrives
            wake.clear()

    def new_gold() -> None:
        """A new serving copy is in use: forget answers computed from the old one, warm again."""
        dropped = cache.drop(lambda k: k[0] not in NOT_FROM_GOLD and k not in KEEP_STATUS)
        log.info("gold now from %s; %d cached answers dropped", state["lake"].gold_source, dropped)
        wake.set()

    def serving_loop() -> None:
        while not stop.is_set():
            try:
                if state["lake"].refresh_gold():
                    new_gold()
                if state["lake"].refresh_journeys():  # same data: cached answers stay valid
                    log.info("journeys now from %s", state["lake"].journeys_source)
            except Exception:  # keep serving the copy in use; try again shortly
                log.exception("switching to the new serving copy failed")
            stop.wait(SERVING_CHECK_S)

    Day = Query(None, description="UK local date (YYYY-MM-DD); default: the latest day in gold")

    @app.get("/api/days", tags=["gold"], summary="The first and last day with data")
    def days() -> dict:
        return cached("days")

    @app.get("/api/pulse", tags=["gold"], summary="Headline numbers for one day")
    def pulse(day: date | None = Day) -> dict:
        d = resolve(day)
        return cached("pulse", d)

    @app.get("/api/hotspots", tags=["gold"], summary="Where delay was created")
    def hotspots(
        day: date | None = Day,
        hour: int | None = Query(
            None, ge=0, le=23, description="UK local hour; default: whole day"
        ),
        limit: int = Query(25, ge=1, le=100),
    ) -> list[dict]:
        d = resolve(day)
        return cached("hotspots", d, hour, limit)

    @app.get("/api/incidents", tags=["gold"], summary="Knock-on incident clusters")
    def incidents(day: date | None = Day, limit: int = Query(20, ge=1, le=100)) -> list[dict]:
        d = resolve(day)
        return cached("incidents", d, limit)

    @app.get(
        "/api/incidents/{stanox}/{start}",
        tags=["gold"],
        summary="One incident, train by train, and where the delay went",
    )
    def incident(
        stanox: Annotated[str, Path(pattern=r"^[0-9]{5}$", description="STANOX of the incident")],
        start: Annotated[datetime, Path(description="cluster_start, as /api/incidents gives it")],
    ) -> dict:
        if start.tzinfo is None:
            start = start.replace(tzinfo=UTC)  # gold times are UTC
        day = start.astimezone(ZoneInfo("Europe/London")).date()
        result = cached("incident", day, stanox, start)
        if result is None:
            raise HTTPException(status_code=404, detail="No such incident.")
        return result

    @app.get("/api/journeys", tags=["journeys"], summary="Trains that ran as a headcode")
    def journeys(
        headcode: Annotated[
            str,
            Query(pattern=r"^[0-9][A-Za-z][0-9]{2}$", description="Public train code, e.g. 1Y07"),
        ],
        day: date | None = Day,
    ) -> list[dict]:
        d = resolve(day)
        return cached("journeys", d, headcode.upper())

    @app.get(
        "/api/journeys/{train_id}",
        tags=["journeys"],
        summary="One train's journey: every report, its losses and the incidents behind them",
    )
    def train_journey(
        train_id: Annotated[
            str, Path(pattern=r"^[0-9A-Z]{10}$", description="TRUST train_id, from /api/journeys")
        ],
        day: date | None = Day,
    ) -> dict:
        d = resolve(day)
        result = cached("journey", d, train_id)
        if result is None:
            raise HTTPException(status_code=404, detail="No journey for this train on this day.")
        return result

    @app.get("/api/rankings", tags=["gold"], summary="Rankings with trend and rank movement")
    def ranking(
        kind: Annotated[
            Literal["operators", "stations", "delay"],
            Query(description="operators / stations: on-time %; delay: delay created per place"),
        ] = "operators",
        period: Annotated[
            int,
            Query(description="Days ranked (1, 7 or 14) ending on `day`, against the days before"),
        ] = 7,
        order: Annotated[
            Literal["best", "worst"], Query(description="Rank 1 first, or last")
        ] = "best",
        q: Annotated[str | None, Query(max_length=40, description="Name contains, or CRS")] = None,
        limit: Annotated[int, Query(ge=1, le=500)] = 100,
        day: date | None = Day,
    ) -> dict:
        if period not in rankings.PERIODS:
            raise HTTPException(status_code=422, detail="period must be 1, 7 or 14 days.")
        d = resolve(day)
        return rankings.view(cached("rankings", d, kind, period), order, q, limit)

    @app.get("/api/rankings/operators", tags=["gold"], summary="Operators by on-time %")
    def operator_rankings(
        day: date | None = Day,
        days: int = Query(14, ge=1, le=31, description="Days in the trend, ending on `day`"),
        min_arrivals: int = Query(300, ge=0, le=100_000),
    ) -> list[dict]:
        d = resolve(day)
        return cached("operators", d, days, min_arrivals)

    @app.get("/api/stations/{code}", tags=["gold"], summary="One location's day (CRS or STANOX)")
    def station(
        code: str = Path(pattern=r"^([A-Za-z]{3}|[0-9]{5})$", description="CRS (BHM) or STANOX"),
        day: date | None = Day,
    ) -> dict:
        d = resolve(day)
        location = cache.get(
            ("location", code.upper()), lambda: gold.find_location(lake_query, code)
        )
        if location is None:
            raise HTTPException(status_code=404, detail="No such location.")
        return cache.get(
            ("station", location["stanox"], d),
            lambda: gold.station(lake_query, location, d),
            ttl_for((d,)),
        )

    status_dir = FilePath(os.environ.get("API_STATUS_DIR", "/status"))

    def status_part(name: str, read):
        """Lake parts of the status page, cached on their own TTLs and warmed (warm_loop)."""
        return cache.get(
            ("status", name), lambda: read(state["lake"].query), STATUS_LAKE_TTL_S[name]
        )

    @app.get("/api/status", tags=["meta"], summary="Freshness per layer, checks, jobs, alarms")
    def system_status() -> dict:
        def read():
            return status.status(state["lake"].query, status_dir, through=status_part)

        return cache.get(("status",), read, STATUS_TTL_S)

    # Data Explorer (12c.3): catalog, previews and read-only SQL behind a login (ADR-019).
    login, catalog, sandbox = explorer or data_explorer.from_env(dict(os.environ))
    app.include_router(data_explorer.router(login, catalog, sandbox, cache))

    # The product frontend (web/, built into the image): static assets, and index.html for every
    # app route (/map, /journeys ...) so the browser's router can take over.
    web = FilePath(web_dir or os.environ.get("API_WEB_DIR", "/app/web"))
    if (web / "index.html").is_file():
        app.mount("/assets", StaticFiles(directory=web / "assets"), name="assets")
        root = web.resolve()

        # HEAD too: uptime checkers and link previews often send HEAD, which GET routes refuse.
        @app.api_route("/{path:path}", methods=["GET", "HEAD"], include_in_schema=False)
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

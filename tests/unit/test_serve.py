"""The API without a lakehouse (task 12a.2): health, readiness, caching, errors, value types."""

from datetime import date, datetime
from decimal import Decimal

from fastapi.testclient import TestClient

from serve.app import create_app
from serve.cache import TTLCache
from serve.lake import plain, quote


class FakeLake:
    def __init__(self, rows=None, error=None):
        self.rows, self.error, self.calls = rows or [], error, 0

    def query(self, sql, params=None):
        self.calls += 1
        if self.error:
            raise self.error
        return self.rows


def client(lake):
    return TestClient(create_app(lake=lake, cache_ttl_s=60))


def test_health_does_not_touch_the_lake():
    lake = FakeLake()
    with client(lake) as c:
        assert c.get("/api/health").json() == {"status": "ok"}
    assert lake.calls == 0


def test_ready_reports_gold_freshness_and_is_cached():
    lake = FakeLake(
        [{"gold_latest_received_at": "2026-12-10T12:00:00", "gold_latest_day": "2026-12-10"}]
    )
    with client(lake) as c:
        first = c.get("/api/ready").json()
        c.get("/api/ready")
    assert first["status"] == "ready" and first["gold_latest_day"] == "2026-12-10"
    assert lake.calls == 1  # the second request came from the cache


def test_a_lake_failure_is_a_503_without_internals():
    lake = FakeLake(error=RuntimeError("s3://warehouse/secret-path: access denied"))
    with client(lake) as c:
        response = c.get("/api/ready")
    assert response.status_code == 503
    assert "secret-path" not in response.text and "s3://" not in response.text


def test_docs_are_served():
    with client(FakeLake()) as c:
        assert c.get("/api/docs").status_code == 200
        assert c.get("/api/openapi.json").json()["info"]["title"] == "RailStream API"


def test_cache_expires_and_computes_once_per_key():
    now = [0.0]
    cache = TTLCache(ttl_s=10, clock=lambda: now[0])
    calls = []
    compute = lambda: calls.append(1) or len(calls)  # noqa: E731
    assert cache.get(("a",), compute) == 1
    assert cache.get(("a",), compute) == 1
    now[0] = 11
    assert cache.get(("a",), compute) == 2
    assert cache.get(("b",), compute) == 3


def test_values_become_json_friendly():
    assert plain(Decimal("125998")) == 125998 and plain(Decimal("89.9")) == 89.9
    assert plain(date(2026, 11, 18)) == "2026-11-18"
    assert plain(datetime(2026, 11, 18, 8, 30)) == "2026-11-18T08:30:00"


def test_sql_literals_escape_quotes():
    assert quote("it's") == "'it''s'"


def test_duckdb_can_return_time_zone_aware_timestamps():
    # The API image once lacked pytz, which DuckDB needs for TIMESTAMPTZ (found on deploy).
    import duckdb

    value = duckdb.connect().execute("SELECT TIMESTAMPTZ '2026-11-18 08:30:00+00'").fetchone()[0]
    assert plain(value).startswith("2026-11-18T08:30:00")


def test_frontend_routes_serve_the_app_and_api_typos_stay_404(tmp_path):
    (tmp_path / "assets").mkdir()
    (tmp_path / "index.html").write_text("<div id=root></div>")
    (tmp_path / "assets" / "app.js").write_text("console.log(1)")
    (tmp_path / "favicon.svg").write_text("<svg/>")
    (tmp_path.parent / "secret.txt").write_text("not for the web")
    with TestClient(create_app(lake=FakeLake(), cache_ttl_s=60, web_dir=str(tmp_path))) as c:
        assert "id=root" in c.get("/").text
        assert "id=root" in c.get("/map").text  # the browser router handles app routes
        assert c.head("/").status_code == 200  # uptime checkers use HEAD
        assert c.get("/assets/app.js").text == "console.log(1)"
        assert c.get("/favicon.svg").text == "<svg/>"
        assert c.get("/api/no-such-endpoint").status_code == 404
        assert "not for the web" not in c.get("/../secret.txt").text
        assert "not for the web" not in c.get("/%2e%2e/secret.txt").text


def test_refresh_recomputes_whatever_the_age_and_ttl_can_be_longer():
    now = [0.0]
    cache = TTLCache(ttl_s=10, clock=lambda: now[0])
    calls = []
    compute = lambda: calls.append(1) or len(calls)  # noqa: E731
    assert cache.get(("a",), compute) == 1
    assert cache.refresh(("a",), compute) == 2  # the warmer: new value now
    now[0] = 15
    assert cache.get(("a",), compute, ttl_s=3600) == 2  # a final day keeps its value
    assert cache.get(("a",), compute) == 3


def test_responses_are_compressed_and_assets_cached_for_a_year(tmp_path):
    (tmp_path / "assets").mkdir()
    (tmp_path / "index.html").write_text("<div id=root></div>")
    (tmp_path / "assets" / "app-abc123.js").write_text("console.log(1);" * 200)
    with TestClient(create_app(lake=FakeLake(), cache_ttl_s=60, web_dir=str(tmp_path))) as c:
        js = c.get("/assets/app-abc123.js", headers={"Accept-Encoding": "gzip"})
        assert js.headers["content-encoding"] == "gzip"
        assert "immutable" in js.headers["cache-control"]
        assert "no-cache" in c.get("/").headers["cache-control"]  # new builds show at once


def test_rate_limit_per_client_with_retry_after():
    from serve.ratelimit import RateLimiter

    now = [0.0]
    limiter = RateLimiter(burst=3, per_s=1, clock=lambda: now[0])
    assert [limiter.take("a") for _ in range(3)] == [0, 0, 0]
    assert limiter.take("a") == 1.0  # empty: one token a second
    assert limiter.take("b") == 0  # another client is unaffected
    now[0] = 1.0
    assert limiter.take("a") == 0
    assert RateLimiter.retry_after(0.2) == "1"


def test_api_answers_429_when_a_client_floods_it():
    from serve.ratelimit import RateLimiter

    class Lake:
        def query(self, sql, params=None):
            return [{"gold_latest_received_at": None, "gold_latest_day": None}]

    limiter = RateLimiter(burst=2, per_s=0.001)
    client = TestClient(
        create_app(lake=Lake(), web_dir="/nonexistent", warm=False, limiter=limiter)
    )
    assert [client.get("/api/ready").status_code for _ in range(2)] == [200, 200]
    flooded = client.get("/api/ready")
    assert flooded.status_code == 429 and int(flooded.headers["Retry-After"]) >= 1
    assert client.get("/api/health").status_code == 200  # exempt: container health checks

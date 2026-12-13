"""Rankings (task 12c.2): periods, ranks, movement and trends on an in-memory lake.

Two weeks ending 18 Nov 2026: operator A improves (80 % -> 90 %) while B slips (95 % -> 85 %),
so they swap places; C runs too few trains to be ranked. Places: Y created more delay than X in
the first week, X more in the second.
"""

# ruff: noqa: E501  (fixture rows: one row per line reads best)

from datetime import date, timedelta

import duckdb
import pytest
from fastapi.testclient import TestClient

from serve.app import create_app
from serve.lake import Lake, link_gold

DAYS = [date(2026, 11, 5) + timedelta(days=i) for i in range(14)]  # 5-18 Nov
SECOND_WEEK = DAYS[7:]


def setup_sql() -> str:
    punct, hot = [], []
    for d in DAYS:
        second = d in SECOND_WEEK
        punct += [
            f"('{d}', 'AA', 'Alpha Rail', 'regional', '10000', 'ALPHA TOWN', 'ALP', 100, {90 if second else 80}, 300)",
            f"('{d}', 'BB', 'Beta Trains', 'long_distance', '20000', 'BETA CITY', 'BET', 100, {85 if second else 95}, 200)",
            f"('{d}', 'CC', 'Tiny Line', 'regional', '30000', 'HALT', NULL, 2, 2, 0)",
        ]
        hot += [
            f"('{d}', '40000', 'X JUNCTION', NULL, {100 if second else 10}, 50, 20)",
            f"('{d}', '50000', 'Y STATION', 'YYY', {30 if second else 60}, 30, 0)",
        ]
    return f"""
    ATTACH ':memory:' AS lake;
    CREATE SCHEMA lake.gold;
    CREATE TABLE lake.gold.punctuality_hourly (local_date DATE, toc_id VARCHAR, operator_name VARCHAR,
      service_group VARCHAR, destination_stanox VARCHAR, destination_name VARCHAR, destination_crs VARCHAR,
      arrivals BIGINT, on_time_arrivals BIGINT, sum_delay_min BIGINT);
    INSERT INTO lake.gold.punctuality_hourly VALUES {", ".join(punct)};
    CREATE TABLE lake.gold.delay_hotspots (local_date DATE, loc_stanox VARCHAR, location_name VARCHAR,
      crs VARCHAR, delay_gained_min BIGINT, passenger_delay_gained_min BIGINT, origin_delay_min BIGINT);
    INSERT INTO lake.gold.delay_hotspots VALUES {", ".join(hot)};
    """


@pytest.fixture
def api():
    lake = Lake.__new__(Lake)
    lake.db = duckdb.connect()
    lake.db.execute(setup_sql())
    link_gold(lake.db, "lake.gold")
    with TestClient(create_app(lake=lake, cache_ttl_s=60)) as client:
        yield client


def get(api, **params):
    response = api.get("/api/rankings", params={"day": "2026-11-18", **params})
    assert response.status_code == 200, response.text
    return response.json()


def test_operators_swap_places_week_on_week(api):
    r = get(api, kind="operators", period=7)
    assert (r["period"], r["previous_period"]) == (
        ["2026-11-12", "2026-11-18"],
        ["2026-11-05", "2026-11-11"],
    )
    rows = [(x["key"], x["rank"], x["value"], x["previous_rank"], x["movement"]) for x in r["rows"]]
    assert rows == [("AA", 1, 90.0, 2, 1), ("BB", 2, 85.0, 1, -1)]  # CC: too few arrivals
    alpha = r["rows"][0]
    assert (alpha["arrivals"], alpha["avg_delay_min"], alpha["previous_value"]) == (700, 3.0, 80.0)
    assert len(alpha["trend"]) == 28 and alpha["trend"][-1] == 90.0 and alpha["trend"][0] is None
    assert r["min_arrivals"] == 350


def test_stations_rank_by_trains_ending_there(api):
    r = get(api, kind="stations", period=1)
    assert [(x["name"], x["crs"], x["rank"]) for x in r["rows"]] == [
        ("ALPHA TOWN", "ALP", 1),
        ("BETA CITY", "BET", 2),
    ]


def test_places_rank_by_delay_created(api):
    r = get(api, kind="delay", period=7)
    rows = [(x["name"], x["rank"], x["value"], x["movement"]) for x in r["rows"]]
    assert rows == [("X JUNCTION", 1, 700, 1), ("Y STATION", 2, 210, -1)]
    assert r["rows"][0]["late_start_share_pct"] == 20.0 and r["rows"][0]["trend"][-1] == 100


def test_search_order_and_limit_keep_the_ranks(api):
    r = get(api, kind="delay", period=7, order="worst", limit=1)
    assert (r["total"], r["matched"]) == (2, 2)
    assert [(x["name"], x["rank"]) for x in r["rows"]] == [("Y STATION", 2)]
    found = get(api, kind="delay", period=7, q="yyy")  # a CRS code
    assert [(x["name"], x["rank"]) for x in found["rows"]] == [("Y STATION", 2)]


@pytest.mark.parametrize(
    "params",
    [{"kind": "trains"}, {"period": 3}, {"period": "week"}, {"order": "random"}, {"limit": 0}],
)
def test_bad_ranking_requests(api, params):
    assert api.get("/api/rankings", params={"day": "2026-11-18", **params}).status_code == 422

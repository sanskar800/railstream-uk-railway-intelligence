"""Gold endpoints (task 12a.4): the real SQL against an in-memory DuckDB laid out like the lake."""

import duckdb
import pytest
from fastapi.testclient import TestClient

from serve.app import create_app
from serve.gold import headcode
from serve.lake import Lake, link_gold

SETUP = """
SET GLOBAL TimeZone = 'UTC';
ATTACH ':memory:' AS lake;
CREATE SCHEMA lake.gold;
CREATE TABLE lake.gold.punctuality_hourly (local_date DATE, local_hour INT, toc_id VARCHAR,
  operator_name VARCHAR, service_group VARCHAR, arrivals BIGINT, on_time_arrivals BIGINT,
  latest_received_at TIMESTAMPTZ);
INSERT INTO lake.gold.punctuality_hourly VALUES
  ('2026-11-18', 8, '88', 'GTR', 'regional', 100, 90, '2026-11-18 23:59:00+00'),
  ('2026-11-18', 9, '23', 'Northern', 'regional', 50, 40, '2026-11-18 23:59:00+00'),
  ('2026-11-11', 8, '88', 'GTR', 'regional', 100, 80, '2026-11-11 23:59:00+00'),
  ('2026-11-12', 8, '79', 'c2c', 'regional', 30, 30, '2026-11-12 23:59:00+00');
CREATE TABLE lake.gold.delay_hotspots (local_date DATE, local_hour INT, loc_stanox VARCHAR,
  location_name VARCHAR, crs VARCHAR, delay_gained_min BIGINT, passenger_delay_gained_min BIGINT,
  origin_delay_min BIGINT, trains_gaining_delay BIGINT);
INSERT INTO lake.gold.delay_hotspots VALUES
  ('2026-11-18', 8, '65630', 'BIRMINGHAM NEW STREET', 'BHM', 30, 20, 10, 3),
  ('2026-11-18', 9, '65630', 'BIRMINGHAM NEW STREET', 'BHM', 10, 5, 0, 1),
  ('2026-11-18', 8, '99999', 'SOME JUNCTION', NULL, 50, 0, NULL, 2),
  ('2026-11-11', 8, '65630', 'BIRMINGHAM NEW STREET', 'BHM', 40, 30, 0, 4);
CREATE TABLE lake.gold.reactionary_delay (local_date DATE, loc_stanox VARCHAR,
  location_name VARCHAR, crs VARCHAR, cluster_start TIMESTAMPTZ, cluster_end TIMESTAMPTZ,
  primary_train_id VARCHAR, primary_delay_min BIGINT, reactionary_trains BIGINT,
  reactionary_delay_min BIGINT, passenger_reactionary_delay_min BIGINT, delay_events BIGINT);
INSERT INTO lake.gold.reactionary_delay VALUES
  ('2026-11-18', '65630', 'BIRMINGHAM NEW STREET', 'BHM', '2026-11-18 16:57', '2026-11-18 18:53',
   '771M98MP18', 7, 52, 494, 300, 56),
  ('2026-11-18', '99999', 'SOME JUNCTION', NULL, '2026-11-18 08:00', '2026-11-18 08:40',
   '361G57MP18', 70, 3, 100, 0, 4);
CREATE TABLE lake.gold.incident_events (local_date DATE, loc_stanox VARCHAR,
  location_name VARCHAR, crs VARCHAR, cluster_start TIMESTAMPTZ, event_seq BIGINT,
  train_id VARCHAR, headcode VARCHAR, toc_id VARCHAR, is_passenger BOOLEAN,
  is_primary_train BOOLEAN, event_ts TIMESTAMPTZ, gain_min BIGINT, delay_min BIGINT,
  last_stanox VARCHAR, last_location_name VARCHAR, last_crs VARCHAR, last_ts TIMESTAMPTZ,
  last_delay_min BIGINT, last_delay_gbtt_min BIGINT, later_gain_min BIGINT,
  later_recovered_min BIGINT);
INSERT INTO lake.gold.incident_events VALUES
  -- the Birmingham incident: 1M98 opens it, 2B34 is held behind, 1M98 gains again
  ('2026-11-18', '65630', 'BIRMINGHAM NEW STREET', 'BHM', '2026-11-18 16:57:00+00', 1,
   '771M98MP18', '1M98', '88', true, true, '2026-11-18 16:57:00+00', 7, 9,
   '99999', 'SOME JUNCTION', NULL, '2026-11-18 18:30:00+00', 12, NULL, 3, 0),
  ('2026-11-18', '65630', 'BIRMINGHAM NEW STREET', 'BHM', '2026-11-18 16:57:00+00', 2,
   '712B34MP18', '2B34', '23', true, false, '2026-11-18 17:05:00+00', 10, 10,
   '65630', 'BIRMINGHAM NEW STREET', 'BHM', '2026-11-18 17:30:00+00', 6, 6, 0, 4),
  ('2026-11-18', '65630', 'BIRMINGHAM NEW STREET', 'BHM', '2026-11-18 16:57:00+00', 3,
   '771M98MP18', '1M98', '88', true, true, '2026-11-18 17:20:00+00', 4, 13,
   '99999', 'SOME JUNCTION', NULL, '2026-11-18 18:30:00+00', 12, NULL, 0, 1),
  -- the same trains in other incidents: 2B34 came from the junction, 1M98 went on to it
  ('2026-11-18', '99999', 'SOME JUNCTION', NULL, '2026-11-18 08:00:00+00', 2,
   '712B34MP18', '2B34', '23', true, false, '2026-11-18 08:10:00+00', 5, 5,
   '65630', 'BIRMINGHAM NEW STREET', 'BHM', '2026-11-18 17:30:00+00', 6, 6, 10, 4),
  ('2026-11-18', '99999', 'SOME JUNCTION', NULL, '2026-11-18 18:10:00+00', 1,
   '771M98MP18', '1M98', '88', true, true, '2026-11-18 18:10:00+00', 3, 16,
   '99999', 'SOME JUNCTION', NULL, '2026-11-18 18:30:00+00', 12, NULL, 0, 1);
CREATE TABLE lake.gold.locations (stanox VARCHAR, location_name VARCHAR, crs VARCHAR,
  latitude DOUBLE, longitude DOUBLE);
INSERT INTO lake.gold.locations VALUES
  ('65630', 'BIRMINGHAM NEW STREET', 'BHM', 52.4778, -1.9002),
  ('99999', 'SOME JUNCTION', NULL, NULL, NULL);
"""


@pytest.fixture
def api():
    lake = Lake.__new__(Lake)  # the real query method, on a local database
    lake.db = duckdb.connect()
    lake.db.execute(SETUP)
    link_gold(lake.db, "lake.gold")
    with TestClient(create_app(lake=lake, cache_ttl_s=60)) as client:
        yield client


def test_days_and_default_day(api):
    assert api.get("/api/days").json() == {"first_day": "2026-11-11", "last_day": "2026-11-18"}
    assert api.get("/api/pulse").json()["day"] == "2026-11-18"  # latest day by default


def test_pulse_headline_numbers(api):
    p = api.get("/api/pulse", params={"day": "2026-11-18"}).json()
    assert (p["arrivals"], p["on_time_arrivals"], p["on_time_pct"]) == (150, 130, 86.7)
    assert (p["delay_created_min"], p["passenger_delay_created_min"]) == (90, 25)
    assert (p["late_start_min"], p["late_start_share_pct"]) == (10, 11.1)
    assert p["knock_on"] == {"clusters": 2, "trains": 55, "minutes": 594}
    assert len(p["hourly"]) == 24 and p["hourly"][8] == {
        "hour": 8,
        "delay_min": 80,
        "passenger_delay_min": 20,
    }
    assert p["hourly"][3]["delay_min"] == 0  # hours without data are zeros, not gaps
    assert p["same_weekday_last_week"] == {
        "day": "2026-11-11",
        "on_time_pct": 80.0,
        "delay_created_min": 40,
    }


def test_hotspots_rank_and_mark_what_is_not_on_the_map(api):
    rows = api.get("/api/hotspots", params={"day": "2026-11-18"}).json()
    assert [(r["rank"], r["stanox"], r["delay_min"], r["on_map"]) for r in rows] == [
        (1, "99999", 50, False),
        (2, "65630", 40, True),
    ]
    assert rows[1]["latitude"] == 52.4778 and rows[1]["late_start_min"] == 10
    by_hour = api.get("/api/hotspots", params={"day": "2026-11-18", "hour": 9}).json()
    assert [(r["stanox"], r["delay_min"]) for r in by_hour] == [("65630", 10)]


def test_incidents_carry_the_public_train_code(api):
    rows = api.get("/api/incidents", params={"day": "2026-11-18"}).json()
    assert rows[0]["primary_headcode"] == "1M98" and rows[0]["reactionary_delay_min"] == 494
    assert rows[0]["on_map"] and not rows[1]["on_map"]
    assert "primary_train_id" not in rows[0]


def test_incident_replays_each_train_and_where_its_delay_went(api):
    i = api.get("/api/incidents/65630/2026-11-18T16:57:00Z").json()
    assert (i["name"], i["day"], i["primary_headcode"], i["on_map"]) == (
        "BIRMINGHAM NEW STREET", "2026-11-18", "1M98", True,
    )  # fmt: skip
    events = i["events"]
    assert [(e["seq"], e["headcode"], e["gain_min"], e["is_primary_train"]) for e in events] == [
        (1, "1M98", 7, True), (2, "2B34", 10, False), (3, "1M98", 4, True),
    ]  # fmt: skip
    assert [e["operator"] for e in events[:2]] == ["GTR", "Northern"]
    # where each train carried its delay: its latest report, on the map or not
    assert events[0]["went_to"]["stanox"] == "99999" and not events[0]["went_to"]["on_map"]
    assert events[1]["went_to"]["public_delay_min"] == 6 and events[1]["went_to"]["on_map"]
    # the chain: 2B34 came from the junction incident; 1M98 went on to a later one there
    assert events[1]["came_from"]["time"] == "2026-11-18T08:10:00+00:00"
    assert events[1]["went_on_to"] is None and events[0]["came_from"] is None
    assert events[2]["went_on_to"]["cluster_start"] == "2026-11-18T18:10:00+00:00"
    assert i["spread"] == {
        "trains": 2,
        "places_reached": 2,
        "late_at_last_report": 2,
        "minutes_late_at_last_report": 18,
        "trains_in_later_incidents": 1,
    }
    # the same instant written with an offset finds the same incident
    same = api.get("/api/incidents/65630/2026-11-18T16:57:00%2B00:00").json()
    assert same["events"] == events


def test_operator_rankings_with_daily_series(api):
    rows = api.get(
        "/api/rankings/operators", params={"day": "2026-11-18", "min_arrivals": 0}
    ).json()
    assert [(r["rank"], r["toc_id"], r["on_time_pct"]) for r in rows] == [
        (1, "88", 90.0),
        (2, "23", 80.0),
    ]
    assert rows[0]["period_on_time_pct"] == 85.0  # (90 + 80) / (100 + 100)
    assert [d["day"] for d in rows[0]["daily"]] == ["2026-11-11", "2026-11-18"]
    # c2c ran only on 12 Nov: not ranked for 18 Nov, even with min_arrivals=0 (was a 500)
    assert api.get("/api/rankings/operators", params={"day": "2026-11-18"}).json() == []


def test_station_by_crs_and_by_stanox(api):
    s = api.get("/api/stations/bhm", params={"day": "2026-11-18"}).json()
    assert (s["stanox"], s["delay_created_min"], s["trains_delayed"]) == ("65630", 40, 4)
    assert (s["late_start_share_pct"], s["rank"]) == (25.0, 2)
    assert s["incidents"][0]["primary_headcode"] == "1M98"
    assert api.get("/api/stations/65630", params={"day": "2026-11-18"}).json()["crs"] == "BHM"


@pytest.mark.parametrize(
    ("path", "params", "status"),
    [
        ("/api/hotspots", {"hour": 24}, 422),
        ("/api/hotspots", {"limit": 1000}, 422),
        ("/api/pulse", {"day": "not-a-date"}, 422),
        ("/api/stations/BHM'; DROP TABLE x;--", {}, 422),  # never reaches SQL
        ("/api/stations/ZZZ", {}, 404),
        ("/api/incidents/65630/2026-11-18T10:00:00Z", {}, 404),  # no incident starts then
        ("/api/incidents/BHM/2026-11-18T16:57:00Z", {}, 422),  # STANOX only
        ("/api/incidents/65630/yesterday", {}, 422),
    ],
)
def test_bad_input_is_refused(api, path, params, status):
    assert api.get(path, params=params).status_code == status


def test_headcode():
    assert headcode("121Y07M618") == "1Y07" and headcode(None) is None

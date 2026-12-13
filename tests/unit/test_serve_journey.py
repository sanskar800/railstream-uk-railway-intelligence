"""Journeys (tasks 12c.1, 12c.1b): the real SQL against an in-memory DuckDB laid out like the
lake, on a small copy of the golden 1Y07 journey of 18 Nov 2026 (findings F33)."""

# ruff: noqa: E501  (fixture rows: one report per line reads best)

import re
from pathlib import Path

import duckdb
import pytest
from fastapi.testclient import TestClient

from serve import journey
from serve.app import create_app
from serve.lake import Lake, link_gold, link_silver

SILVER_ROW = (
    "('{train}', '{ev}', '{pev}', '2026-11-18 {actual}:00+00', '2026-11-18 {planned}:00+00', "
    "{gbtt}, '{stanox}', '{name}', {crs}, NULL, '{toc}', {delay}, '{status}', {unresolved}, "
    "'2026-11-18 {actual}:30+00', '{key}')"
)


def report(key, train, ev, actual, planned, stanox, name, delay, gbtt=None, crs=None, pev=None,
           status="LATE", unresolved="false", toc="61"):  # fmt: skip
    return SILVER_ROW.format(
        train=train, ev=ev, pev=pev or ev, actual=actual, planned=planned,
        gbtt=f"'2026-11-18 {gbtt}:00+00'" if gbtt else "NULL", stanox=stanox, name=name.replace("'", "''"),
        crs=f"'{crs}'" if crs else "NULL", toc=toc, delay=delay, status=status,
        unresolved=unresolved, key=key,
    )  # fmt: skip


Y07 = "121Y07M618"
REPORTS = [
    report("a", Y07, "DEPARTURE", "06:02", "06:00", "09022", "EDINBURGH", 2, gbtt="06:00", crs="EDB"),
    report("b", Y07, "DEPARTURE", "06:20", "06:19", "09100", "DUNBAR", 1),
    report("c", Y07, "ARRIVAL", "06:59", "06:40", "08100", "ALNMOUTH", 19),
    report("d", Y07, "ARRIVAL", "07:30", "07:14", "08300", "NEWCASTLE", 16, gbtt="07:15", crs="NCL"),
    report("x", Y07, "ARRIVAL", "07:50", "07:49", "08350", "SOMEWHERE", 5, status="OFF ROUTE"),
    report("y", Y07, "ARRIVAL", "07:55", "07:55", "08360", "BAD MATCH", 999),  # artefact (F34)
    report("e", Y07, "ARRIVAL", "08:19", "08:00", "16000", "YORK", 19, gbtt="08:01", crs="YRK"),
    report("f", Y07, "ARRIVAL", "10:29", "10:07", "87701", "KING'S CROSS LONDON", 21, gbtt="10:03", crs="KGX"),
    # the second 1Y07 that day, and a train that left late
    report("g", "631Y07MA18", "DEPARTURE", "07:18", "07:18", "54311", "LEEDS", 0, crs="LDS"),
    report("h", "771M98MP18", "DEPARTURE", "16:05", "16:00", "65630", "BIRMINGHAM NEW STREET", 5, gbtt="16:00", crs="BHM", toc="88"),
]  # fmt: skip

SETUP = f"""
SET GLOBAL TimeZone = 'UTC';
ATTACH ':memory:' AS lake;
CREATE SCHEMA lake.silver;
CREATE SCHEMA lake.gold;
CREATE TABLE lake.silver.trust_movement (train_id VARCHAR, event_type VARCHAR,
  planned_event_type VARCHAR, actual_ts TIMESTAMPTZ, planned_ts TIMESTAMPTZ, gbtt_ts TIMESTAMPTZ,
  loc_stanox VARCHAR, location_name VARCHAR, crs VARCHAR, platform VARCHAR, toc_id VARCHAR,
  delay_min BIGINT, variation_status VARCHAR, identity_unresolved BOOLEAN,
  msg_queue_ts TIMESTAMPTZ, event_key VARCHAR);
INSERT INTO lake.silver.trust_movement VALUES {", ".join(REPORTS)};
CREATE TABLE lake.gold.incident_events (local_date DATE, loc_stanox VARCHAR,
  cluster_start TIMESTAMPTZ, event_seq BIGINT, train_id VARCHAR, headcode VARCHAR,
  is_primary_train BOOLEAN, event_ts TIMESTAMPTZ, gain_min BIGINT);
INSERT INTO lake.gold.incident_events VALUES
  ('2026-11-18', '08100', '2026-11-18 06:33:00+00', 1, '211A00MA18', '1A00', true, '2026-11-18 06:33:00+00', 6),
  ('2026-11-18', '08100', '2026-11-18 06:33:00+00', 2, '{Y07}', '1Y07', false, '2026-11-18 06:59:00+00', 18),
  ('2026-11-18', '16000', '2026-11-18 07:40:00+00', 1, '311V48MA18', '1V48', true, '2026-11-18 07:40:00+00', 3),
  ('2026-11-18', '16000', '2026-11-18 07:40:00+00', 2, '{Y07}', '1Y07', false, '2026-11-18 08:19:00+00', 3),
  ('2026-11-18', '16000', '2026-11-18 07:40:00+00', 3, '411S04MA18', '1S04', false, '2026-11-18 08:24:00+00', 4);
CREATE TABLE lake.gold.locations (stanox VARCHAR, latitude DOUBLE, longitude DOUBLE);
INSERT INTO lake.gold.locations VALUES ('16000', 53.958, -1.093), ('87701', 51.532, -0.123);
CREATE TABLE lake.gold.punctuality_hourly (local_date DATE, toc_id VARCHAR, operator_name VARCHAR);
INSERT INTO lake.gold.punctuality_hourly VALUES ('2026-11-18', '61', 'LNER'), ('2026-11-18', '88', 'CrossCountry');
"""


@pytest.fixture
def api():
    lake = Lake.__new__(Lake)
    lake.db = duckdb.connect()
    lake.db.execute(SETUP)
    link_gold(lake.db, "lake.gold")
    link_silver(lake.db)
    with TestClient(create_app(lake=lake, cache_ttl_s=60)) as client:
        yield client


def test_search_lists_every_train_with_that_code(api):
    rows = api.get("/api/journeys", params={"headcode": "1y07", "day": "2026-11-18"}).json()
    assert [(r["train_id"], r["origin"]["name"], r["destination"]["crs"]) for r in rows] == [
        (Y07, "EDINBURGH", "KGX"),
        ("631Y07MA18", "LEEDS", "LDS"),
    ]
    assert rows[0]["operator"] == "LNER"


def test_journey_story_facts_match_the_golden_journey(api):
    j = api.get(f"/api/journeys/{Y07}", params={"day": "2026-11-18"}).json()
    # off-route and implausible reports are left out, as in gold (metrics.md §2)
    assert [s["name"] for s in j["stops"]] == [
        "EDINBURGH", "DUNBAR", "ALNMOUTH", "NEWCASTLE", "YORK", "KING'S CROSS LONDON",
    ]  # fmt: skip
    assert j["last_report"]["public_delay_min"] == 26  # 10:29 against the public 10:03
    losses = [(x["name"], x["gain_min"], x["incident"]["primary_headcode"]) for x in j["losses"]]
    assert losses == [("ALNMOUTH", 18, "1A00"), ("YORK", 3, "1V48")]
    york = j["losses"][1]["incident"]
    assert (york["role"], york["trains"], york["knock_on_min"]) == ("caught", 3, 7)
    assert [(r["name"], r["recovered_min"]) for r in j["recoveries"]] == [("NEWCASTLE", 3)]
    # 2 at the start + 21 lost - 3 made back + 1 in small steps (-1, +2) = 21
    assert j["breakdown"] == {
        "start_delay_min": 2,
        "lost_min": 21,
        "recovered_min": 3,
        "small_steps_min": 1,
        "final_delay_min": 21,
    }
    assert j["stops"][4]["on_map"] and not j["stops"][0]["on_map"]


def test_a_late_start_is_a_loss_and_missing_gold_is_flagged(api):
    j = api.get("/api/journeys/771M98MP18", params={"day": "2026-11-18"}).json()
    start = j["losses"][0]
    assert (start["late_start"], start["gain_min"], start["in_gold"]) == (True, 5, False)
    assert start["incident"] is None and j["operator"] == "CrossCountry"


@pytest.mark.parametrize(
    ("path", "params", "status"),
    [
        (f"/api/journeys/{Y07}", {"day": "2026-11-19"}, 404),
        ("/api/journeys/121Y07M6", {"day": "2026-11-18"}, 422),
        ("/api/journeys", {"headcode": "Y07"}, 422),
        ("/api/journeys", {"headcode": "1Y07'--"}, 422),
    ],
)
def test_bad_journey_requests(api, path, params, status):
    assert api.get(path, params=params).status_code == status


def test_thresholds_equal_the_dbt_project():
    """The journey repeats int_delay_changes' rules for one train: same thresholds as dbt."""
    text = (Path(__file__).parents[2] / "transform" / "dbt_project.yml").read_text()
    found = dict(
        re.findall(r"^\s+(delay_step_threshold_min|implausible_delay_min): (\d+)", text, re.M)
    )
    assert int(found["delay_step_threshold_min"]) == journey.STEP_MIN
    assert int(found["implausible_delay_min"]) == journey.IMPLAUSIBLE_MIN


def test_the_nightly_copy_answers_exactly_as_iceberg(tmp_path):
    """ADR-020: past days come from the sorted journey copy, with the same answers."""
    from datetime import UTC, date, datetime

    from orchestration import serving
    from serve.lake import LIVE_SILVER, RECENT_SILVER

    src = tmp_path / "lake.duckdb"
    with duckdb.connect() as db:
        db.execute(SETUP)
        db.execute(f"ATTACH '{src}' AS src; COPY FROM DATABASE lake TO src; DETACH src")
    out = tmp_path / "serving"
    result = serving.publish_journeys(
        out,
        lambda con: con.execute(f"ATTACH '{src}' AS lake (READ_ONLY)"),
        now=datetime(2026, 11, 21, 5, 0, tzinfo=UTC),
    )
    assert result["rows"] == len(REPORTS)
    assert result["covered"] == ["2026-11-06T00:00:00+00:00", "2026-11-21T00:00:00+00:00"]

    def client(lake):
        return TestClient(create_app(lake=lake, cache_ttl_s=60, warm=False))

    live_db = duckdb.connect()
    live_db.execute(SETUP)
    live = Lake(env={}, db=live_db)
    copy_db = duckdb.connect()
    copy_db.execute(SETUP)
    copy = Lake(env={"API_SERVING_DIR": str(out)}, db=copy_db)
    assert copy.silver_for(*journey.day_window(date(2026, 11, 18))) == RECENT_SILVER
    assert copy.silver_for(*journey.day_window(date(2026, 11, 20))) == LIVE_SILVER  # till noon 21st
    copy_db.execute("DELETE FROM lake.silver.trust_movement")  # so only the copy can answer
    with client(live) as a, client(copy) as b:
        for path, params in [
            ("/api/journeys", {"headcode": "1Y07", "day": "2026-11-18"}),
            (f"/api/journeys/{Y07}", {"day": "2026-11-18"}),
            ("/api/journeys/771M98MP18", {"day": "2026-11-18"}),
        ]:
            expected = a.get(path, params=params).json()
            assert expected and b.get(path, params=params).json() == expected

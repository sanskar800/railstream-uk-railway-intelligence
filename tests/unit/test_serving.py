"""The serving copy of gold (ADR-020): publish, incremental refresh, fallback, swap in the API."""

import shutil
from datetime import UTC, date, datetime
from pathlib import Path

import duckdb
import pytest

from orchestration import serving
from orchestration.gold_schedule import dbt_build_args, is_full
from serve.cache import TTLCache
from serve.lake import Lake, link_gold, serving_file

NOW = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)  # window: 11-13 Dec


def make_source(path: Path) -> None:
    """A stand-in for Iceberg gold: one row per table per day, 8-13 Dec."""
    with duckdb.connect(str(path)) as con:
        con.execute("CREATE SCHEMA gold")
        for table in serving.DATED:
            con.execute(
                f"CREATE TABLE gold.{table} AS SELECT d::DATE AS local_date, 1 AS n "
                "FROM range(DATE '2026-12-08', DATE '2026-12-14', INTERVAL 1 DAY) t(d)"
            )
        con.execute("CREATE TABLE gold.locations AS SELECT '16000' AS stanox, 'York' AS name")


@pytest.fixture
def lake_file(tmp_path):
    path = tmp_path / "iceberg.duckdb"
    make_source(path)
    return path


def attacher(path: Path):
    def attach(con):
        con.execute(f"ATTACH '{path}' AS lake (READ_ONLY)")

    return attach


def change(path: Path, sql: str) -> None:
    with duckdb.connect(str(path)) as con:
        con.execute(sql)


def served(directory: Path, sql: str) -> list:
    with duckdb.connect(str(serving.current_file(directory)), read_only=True) as con:
        return con.execute(sql).fetchall()


def test_window_start_is_the_uk_date_minus_two():
    assert serving.window_start(NOW) == date(2026, 12, 11)
    # 00:30 in London on 14 Dec is still 13 Dec in UTC in winter: same here; BST shifts it.
    assert serving.window_start(datetime(2026, 6, 13, 23, 30, tzinfo=UTC)) == date(2026, 6, 12)


def test_first_publish_copies_everything_and_points_current_at_it(tmp_path, lake_file):
    out = tmp_path / "serving"
    result = serving.publish(out, attacher(lake_file), NOW)
    assert result["mode"] == "full" and result["refreshed_from"] == "all"
    assert (out / "CURRENT").read_text().strip() == result["file"] == "gold-20261213T120000.duckdb"
    assert result["rows"]["punctuality_hourly"] == 6 and result["rows"]["locations"] == 1
    assert served(out, "SELECT mode, window_start FROM published") == [("full", date(2026, 12, 11))]
    assert not list(out.glob("*.tmp"))


def test_later_publishes_refresh_only_the_window(tmp_path, lake_file):
    out = tmp_path / "serving"
    serving.publish(out, attacher(lake_file), NOW)
    # A late correction inside the window, and a change to a final day (which it must not copy).
    change(lake_file, "UPDATE gold.punctuality_hourly SET n = 2 WHERE local_date >= '2026-12-09'")
    change(lake_file, "INSERT INTO gold.incident_events VALUES ('2026-12-12', 5)")
    result = serving.publish(out, attacher(lake_file), NOW.replace(minute=15))
    assert result["mode"] == "window" and result["refreshed_from"] == "2026-12-11"
    rows = served(out, "SELECT local_date, n FROM gold.punctuality_hourly ORDER BY 1")
    assert [n for _, n in rows] == [1, 1, 1, 2, 2, 2]  # 9-10 Dec are final: not refreshed
    assert result["rows"]["incident_events"] == 7


def test_after_midnight_the_previous_window_is_refreshed_too(tmp_path, lake_file):
    """A missed publish late on 13 Dec must not leave 11 Dec stale once the window moves on."""
    out = tmp_path / "serving"
    serving.publish(out, attacher(lake_file), NOW)
    change(lake_file, "UPDATE gold.delay_hotspots SET n = 3 WHERE local_date = '2026-12-11'")
    result = serving.publish(out, attacher(lake_file), datetime(2026, 12, 14, 0, 15, tzinfo=UTC))
    assert result["refreshed_from"] == "2026-12-11"  # not 12 Dec, the new window start
    assert served(out, "SELECT n FROM gold.delay_hotspots WHERE local_date = '2026-12-11'") == [
        (3,)
    ]


def test_a_changed_table_shape_falls_back_to_a_full_copy(tmp_path, lake_file):
    out = tmp_path / "serving"
    serving.publish(out, attacher(lake_file), NOW)
    change(lake_file, "ALTER TABLE gold.reactionary_delay ADD COLUMN extra INT DEFAULT 7")
    result = serving.publish(out, attacher(lake_file), NOW.replace(minute=15))
    assert result["mode"] == "full (fallback)"
    assert served(out, "SELECT DISTINCT extra FROM gold.reactionary_delay") == [(7,)]


def test_a_failed_publish_keeps_the_current_file(tmp_path, lake_file):
    out = tmp_path / "serving"
    first = serving.publish(out, attacher(lake_file), NOW)

    def broken(con):
        raise duckdb.IOException("catalog unreachable")

    with pytest.raises(duckdb.IOException):
        serving.publish(out, broken, NOW.replace(minute=15), full=True)
    assert (out / "CURRENT").read_text().strip() == first["file"]
    assert not list(out.glob("*.tmp"))


def test_only_the_last_three_files_are_kept(tmp_path, lake_file):
    out = tmp_path / "serving"
    for minute in (0, 15, 30, 45):
        last = serving.publish(out, attacher(lake_file), NOW.replace(minute=minute))
    names = sorted(p.name for p in out.glob("gold-*.duckdb"))
    assert (
        len(names) == 3 and names[-1] == last["file"] and "gold-20261213T120000.duckdb" not in names
    )


def test_full_builds_every_three_hours_on_the_hour():
    assert is_full(datetime(2026, 12, 13, 12, 0, tzinfo=UTC))
    assert not is_full(datetime(2026, 12, 13, 12, 15, tzinfo=UTC))
    assert not is_full(datetime(2026, 12, 13, 13, 0, tzinfo=UTC))
    assert dbt_build_args(datetime(2026, 12, 13, 21, 0, tzinfo=UTC)) == ""
    frequent = dbt_build_args(datetime(2026, 12, 13, 21, 45, tzinfo=UTC))
    assert frequent == """--vars '{"rebuild_recent_hours": 2}' --exclude tag:heavy"""


def test_heavy_tests_are_tagged():
    """The four reconciliation tests skipped between full builds (measured 101 s of 133 s)."""
    tests = Path(__file__).parents[2] / "transform" / "tests"
    heavy = sorted(p.stem for p in tests.glob("*.sql") if "tags=['heavy']" in p.read_text())
    assert heavy == [
        "assert_golden_day",
        "assert_hotspots_reconcile_with_delay_changes",
        "assert_incident_events_reconcile",
        "assert_punctuality_reconciles_with_staging",
    ]


def test_api_switches_to_each_new_serving_file(tmp_path, lake_file):
    out = tmp_path / "serving"
    iceberg = tmp_path / "api-iceberg.duckdb"  # one process cannot attach one file twice
    shutil.copyfile(lake_file, iceberg)
    db = duckdb.connect()
    db.execute(f"ATTACH '{iceberg}' AS lake (READ_ONLY)")
    lake = Lake(env={"API_SERVING_DIR": str(out)}, db=db)
    assert lake.gold_source is None  # no serving copy yet: Iceberg
    assert lake.query("SELECT count(*) AS n FROM gold.punctuality_hourly") == [{"n": 6}]

    serving.publish(out, attacher(lake_file), NOW)
    assert lake.refresh_gold() and lake.gold_source == serving_file(str(out))
    assert not lake.refresh_gold()  # unchanged

    change(lake_file, "INSERT INTO gold.punctuality_hourly VALUES ('2026-12-13', 9)")
    serving.publish(out, attacher(lake_file), NOW.replace(minute=15))
    assert lake.refresh_gold()
    assert lake.query("SELECT count(*) AS n FROM gold.punctuality_hourly") == [{"n": 7}]
    attached = {r[0] for r in db.execute("SELECT database_name FROM duckdb_databases()").fetchall()}
    assert {"serving_1", "serving_2"} <= attached  # the old one lingers for running queries
    lake._detach("serving_1", 1)
    assert lake.query("SELECT count(*) AS n FROM gold.locations") == [{"n": 1}]


def test_link_gold_skips_tables_a_source_does_not_have():
    db = duckdb.connect()
    db.execute("ATTACH ':memory:' AS lake; CREATE SCHEMA lake.gold")
    db.execute("CREATE TABLE lake.gold.locations AS SELECT 1 AS id")
    link_gold(db, "lake.gold")
    assert db.execute("SELECT id FROM gold.locations").fetchall() == [(1,)]
    with pytest.raises(duckdb.CatalogException):
        db.execute("SELECT * FROM gold.punctuality_hourly")


def test_cache_drop_forgets_only_matching_keys():
    cache = TTLCache(300)
    for key in [("pulse", 1), ("explorer", "catalog"), ("status", "quality")]:
        cache.get(key, lambda: 1)
    assert cache.drop(lambda k: k[0] == "pulse") == 1
    calls = []
    cache.get(("pulse", 1), lambda: calls.append(1))
    cache.get(("explorer", "catalog"), lambda: calls.append(2))
    assert calls == [1]

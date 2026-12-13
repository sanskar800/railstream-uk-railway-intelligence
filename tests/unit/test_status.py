# ruff: noqa: E501
"""System status (12c.4): the minute job's file (ops/status.py) and the API's view of it
(serve/status.py)."""

import json
from datetime import UTC, datetime, timedelta

import duckdb
from fastapi.testclient import TestClient

from ops import status as job
from serve import status
from serve.app import create_app
from serve.lake import link_gold

NOW = datetime(2026, 12, 12, 22, 40, tzinfo=UTC)

LATEST = """build_gold|success|2026-12-12 22:30:00.17105+00|2026-12-12 22:38:53.338878+00
quality_checks|failed|2026-12-12 04:30:00.855422+00|2026-12-12 04:41:36.673493+00
"""
SUCCESS = "build_gold|2026-12-12 22:38:53.338878+00\nquality_checks|2026-12-11 04:42:00+00\n"
PER_DAY = "build_gold|2026-12-11|71|21\nbuild_gold|2026-12-12|87|0\nquality_checks|2026-12-12|0|1\n"
INSPECT = """airflow|running|healthy|0|0|2026-12-11T14:32:33Z|False
spark-bronze|running||0|8|2026-12-10T12:30:21Z|False
spark-silver|running||0|0|2026-12-12T22:39:52Z|True
lakekeeper-migrate|exited||0|0|2026-12-12T22:29:11Z|False
"""


# --- the minute job's file ---------------------------------------------------------------------


def test_scheduled_jobs_summary():
    jobs = {j["dag_id"]: j for j in job.dag_summary(LATEST, SUCCESS, PER_DAY)}
    assert list(jobs) == list(job.DAGS)  # every job listed, in a fixed order
    gold = jobs["build_gold"]
    assert gold["state"] == "success" and gold["duration_s"] == 533
    assert gold["started_at"] == "2026-12-12T22:30:00.171050+00:00"
    assert gold["days"] == [
        {"day": "2026-12-11", "ok": 71, "failed": 21},
        {"day": "2026-12-12", "ok": 87, "failed": 0},
    ]
    assert jobs["quality_checks"]["state"] == "failed"
    assert jobs["quality_checks"]["last_success_at"] == "2026-12-11T04:42:00+00:00"
    assert jobs["refresh_corpus"]["state"] is None and jobs["refresh_corpus"]["days"] == []


def test_containers_leave_out_one_off_runs():
    containers = job.parse_containers(INSPECT)
    assert [c["service"] for c in containers] == ["airflow", "lakekeeper-migrate", "spark-bronze"]
    bronze = containers[2]
    assert bronze["restarts"] == 8 and bronze["health"] is None


def test_history_keeps_24_hours():
    now = NOW.timestamp()
    history = [[now - 25 * 3600, 1], [now - 23 * 3600, 2]]
    assert job.append_history(history, [now, 3], now) == [[now - 23 * 3600, 2], [now, 3]]


def test_status_file_is_written_whole(tmp_path, monkeypatch):
    monkeypatch.setattr(job, "scheduled_jobs", lambda: job.dag_summary(LATEST, SUCCESS, PER_DAY))
    monkeypatch.setattr(
        job, "containers", lambda: (_ for _ in ()).throw(RuntimeError("docker down"))
    )
    measurements = [
        ("table_commit_age_seconds", 41.26, {"table": "silver.trust_movement"}),
        ("gold_build_failures_1h", 0.0, {"host": "h"}),
        ("daily_job_failures_24h", 1.0, {"host": "h"}),
        ("container_crashes", 0.0, {"container": "x"}),
    ]
    for minute in range(2):
        job.write_status(
            NOW + timedelta(minutes=minute), feed_age_s=2.2, feed_error=None, disk_used_pct=41.04,
            measurements=measurements, errors=[], meta=None, status_dir=tmp_path,
        )  # fmt: skip
    written = json.loads((tmp_path / "status.json").read_text())
    assert written["commit_age_s"] == {"silver.trust_movement": 41.3}
    assert written["daily_job_failures_24h"] == 1 and written["gold_build_failures_1h"] == 0
    assert written["containers"] == [] and written["errors"] == ["containers: docker down"]
    assert written["alarms"] == {"readable": False, "reason": "not measured (dry run)"}
    assert written["jobs"][0]["dag_id"] == "build_gold"
    history = json.loads((tmp_path / "history.json").read_text())
    assert len(history) == 2 and history[1][1:] == [2.2, None, 41.3, None, 41.0]
    assert not list(tmp_path.glob("*.tmp"))


# --- the API's view ----------------------------------------------------------------------------


def host_file(**overrides) -> dict:
    return {
        "measured_at": NOW.isoformat(),
        "feed": {"topic": "raw.trust.movement", "age_s": 3.0, "error": None},
        "disk_used_pct": 41.0,
        "commit_age_s": {"bronze.trust_movement": 30.0, "silver.trust_movement": 50.0, "gold.punctuality_hourly": 600.0},
        "jobs": [], "containers": [], "alarms": {"readable": False, "reason": "no permission"}, "errors": [],
        **overrides,
    }  # fmt: skip


def test_layer_states_follow_their_schedules():
    states = {
        x["key"]: x["state"]
        for x in status.layers(host_file(), 0, (NOW - timedelta(minutes=10)).isoformat(), NOW)
    }
    assert states == {
        "feed": "ok",
        "bronze": "ok",
        "silver": "ok",
        "gold": "ok",
        "end_to_end": "ok",
    }
    late = host_file(
        commit_age_s={"silver.trust_movement": 400.0, "gold.punctuality_hourly": 6000.0}
    )
    by_key = {x["key"]: x for x in status.layers(late, 0, None, NOW)}
    assert by_key["silver"]["state"] == "late" and by_key["gold"]["state"] == "down"
    assert by_key["bronze"]["state"] == "unknown" and by_key["end_to_end"]["state"] == "unknown"


def test_an_old_file_only_makes_layers_older():
    # Measured 10 minutes ago: a feed that was 3 s old then is at least 603 s old now.
    feed = status.layers(host_file(), 600, None, NOW)[0]
    assert feed["age_s"] == 603.0 and feed["state"] == "down"


def test_headline_lists_every_problem():
    host = host_file(
        jobs=[{"dag_id": "quality_checks", "state": "failed"}],
        alarms={"readable": True, "items": [{"name": "railstream feed stale", "status": "FIRING"}]},
        containers=[
            {"service": "spark-silver", "state": "exited", "health": None, "exit_code": 137}
        ],
        disk_used_pct=91.0,
    )
    layers = status.layers(host, 0, None, NOW)
    checks = {"checks": [{"check_name": "bronze_empty_hours", "passed": False}]}
    result = status.overall(layers, host, 0, checks)
    texts = [p["text"] for p in result["problems"]]
    assert result["state"] == "down"
    assert "Quality checks failed: bronze_empty_hours." in texts
    assert "Alarm firing: railstream feed stale." in texts
    assert "Last quality_checks run failed." in texts
    assert "Container spark-silver is unhealthy." in texts
    assert "Disk 91.0 % full." in texts
    assert (
        status.overall(status.layers(host_file(), 0, NOW.isoformat(), NOW), host_file(), 0, {})[
            "state"
        ]
        == "ok"
    )
    assert (
        status.overall([], None, None, {})["problems"][0]["text"]
        == "The monitoring job is not reporting."
    )


def test_history_sends_five_minute_worst_values():
    t0 = 1_800_000_000 - 1_800_000_000 % 300
    samples = [
        [t0, 2, 30, 40, 600, 41],
        [t0 + 60, 90, None, 45, 660, 41],
        [t0 + 300, 3, 31, 41, 60, 42],
    ]
    h = status.history(samples)
    assert (
        h["t"] == [t0, t0 + 300]
        and h["feed"] == [90, 3]
        and h["bronze"] == [30, 31]
        and h["gold"] == [660, 60]
    )
    assert status.history(None)["t"] == []


def lake() -> duckdb.DuckDBPyConnection:
    db = duckdb.connect()
    db.execute(
        "SET TimeZone = 'UTC'; ATTACH ':memory:' AS lake; CREATE SCHEMA lake.ops; CREATE SCHEMA lake.gold"
    )
    db.execute(
        "CREATE TABLE lake.gold.punctuality_hourly AS SELECT TIMESTAMPTZ '2026-12-12 22:30:00+00' AS latest_received_at, current_date AS local_date"
    )
    db.execute(
        "CREATE TABLE lake.ops.quality_checks AS SELECT * FROM (VALUES "
        "(TIMESTAMPTZ '2026-12-11 04:32:00+00', DATE '2026-12-10', 'bronze.trust_movement', 'bronze_empty_hours', 'd', true, 0.0, '== 0'),"
        "(TIMESTAMPTZ '2026-12-12 04:39:00+00', DATE '2026-12-11', 'bronze.trust_movement', 'bronze_empty_hours', 'd', false, 6.0, '== 0'),"
        "(TIMESTAMPTZ '2026-12-12 04:39:00+00', DATE '2026-12-11', 'silver.trust_movement', 'silver_null_keys', 'd', true, 0.0, '== 0')"
        ") t(run_at, checked_day, table_name, check_name, description, passed, value, rule)"
    )
    db.execute(
        "CREATE TABLE lake.ops.maintenance_runs AS SELECT * FROM (VALUES "
        "('gold.locations', TIMESTAMPTZ '2026-12-11 03:20:00+00', 5.0, 100, 2, 50, 0, 90, 4, 1000, 900),"
        "('gold.locations', TIMESTAMPTZ '2026-12-12 03:20:00+00', 5.0, 168, 2, 60, 0, 99, 4, 1000, 900),"
        "('silver.trust_movement', TIMESTAMPTZ '2026-12-12 03:01:00+00', 300.0, 1484, 300, 1079, 0, 1857, 50, 9, 8)"
        ") t(table_name, started_at, duration_s, data_files_before, data_files_after, delete_files_before, "
        "delete_files_after, snapshots_before, snapshots_after, data_bytes_before, data_bytes_after)"
    )
    link_gold(db, "lake.gold")
    return db


def query(db):
    def q(sql, params=None):
        cursor = db.cursor()
        result = cursor.execute(sql, params or [])
        columns = [d[0] for d in result.description]
        return [
            {
                k: (v.isoformat() if hasattr(v, "isoformat") else v)
                for k, v in zip(columns, row, strict=True)
            }
            for row in result.fetchall()
        ]

    return q


def test_status_from_file_and_lake(tmp_path):
    (tmp_path / "status.json").write_text(json.dumps(host_file()))
    (tmp_path / "history.json").write_text(
        json.dumps([[int(NOW.timestamp()), 3.0, 30.0, 50.0, 600.0, 41.0]])
    )
    result = status.status(query(lake()), tmp_path, NOW + timedelta(seconds=30))
    assert result["monitor"]["reporting"] and result["monitor"]["age_s"] == 30.0
    end_to_end = result["layers"][-1]
    assert end_to_end["age_s"] == 630.0 and end_to_end["state"] == "ok"
    assert result["quality"]["latest"]["passed"] == 1 and result["quality"]["latest"]["checks"] == 2
    assert result["quality"]["checks"][0]["check_name"] == "bronze_empty_hours"  # failures first
    assert [r["passed"] for r in result["quality"]["runs"]] == [1, 1]  # oldest first
    assert [t["table_name"] for t in result["maintenance"]["tables"]] == [
        "silver.trust_movement",
        "gold.locations",
    ]
    assert result["overall"]["state"] == "late"  # the failed check
    assert len(result["history"]["t"]) == 1


def test_status_still_answers_when_the_lake_is_down(tmp_path):
    (tmp_path / "status.json").write_text(
        json.dumps(host_file(errors=["containers: http://10.0.0.5:2375 refused"]))
    )

    def broken(sql, params=None):
        raise RuntimeError("storage down")

    result = status.status(broken, tmp_path, NOW)
    assert not result["lake_readable"] and result["overall"]["state"] == "down"
    assert result["overall"]["problems"][0]["text"] == "The lakehouse cannot be read."
    assert result["layers"][0]["state"] == "ok"  # the host's view is still there
    assert result["monitor"]["errors"] == ["containers"]  # no internal addresses in public


def test_status_route(tmp_path, monkeypatch):
    (tmp_path / "status.json").write_text(json.dumps(host_file()))
    monkeypatch.setenv("API_STATUS_DIR", str(tmp_path))

    class Lake:
        def __init__(self):
            self.q = query(lake())

        def query(self, sql, params=None):
            return self.q(sql, params)

    client = TestClient(create_app(lake=Lake(), web_dir="/nonexistent", warm=False))
    body = client.get("/api/status").json()
    assert [x["key"] for x in body["layers"]] == ["feed", "bronze", "silver", "gold", "end_to_end"]
    assert body["alarms"] == {"readable": False, "reason": "no permission"}

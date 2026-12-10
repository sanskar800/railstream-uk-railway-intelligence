"""Pipeline health parsing (task 12a.1), without Lakekeeper, Postgres or Docker."""

from ops.pipeline_health import crashes_since, parse_failures, snapshot_age_seconds


def snapshot(snapshot_id, ms):
    return {"snapshot-id": snapshot_id, "timestamp-ms": ms}


def test_commit_age_comes_from_the_current_snapshot():
    metadata = {"current-snapshot-id": 2, "snapshots": [snapshot(1, 0), snapshot(2, 940_000)]}
    assert snapshot_age_seconds(metadata, 1_000) == 60


def test_a_table_without_snapshots_has_no_age():
    assert snapshot_age_seconds({"current-snapshot-id": None, "snapshots": []}, 1_000) is None


def test_clock_skew_never_gives_a_negative_age():
    metadata = {"current-snapshot-id": 1, "snapshots": [snapshot(1, 2_000_000)]}
    assert snapshot_age_seconds(metadata, 1_000) == 0


def test_failures_are_split_into_gold_builds_and_daily_jobs():
    output = "build_gold|3\niceberg_maintenance|1\nquality_checks|1\n"
    assert parse_failures(output) == (3, 2)
    assert parse_failures("") == (0, 0)


def test_a_restart_of_the_same_container_is_a_crash_and_a_new_container_is_not():
    previous = {"silver": ["a", 2], "bronze": ["b", 5], "airflow": ["c", 0]}
    current = {"silver": ["a", 3], "bronze": ["b2", 0], "airflow": ["c", 0], "new": ["d", 1]}
    assert crashes_since(previous, current) == {"silver": 1, "bronze": 0, "airflow": 0, "new": 0}

"""Pipeline health metrics, published with feed age every minute (task 12a.1, findings F38).

The feed alarm only watches whether messages reach Kafka. Everything after that once failed
silently: a storage outage (F36), 737 failed gold builds and 8 silver heap crashes in two weeks
(F38). These metrics watch outcomes, so any cause shows:

- `table_commit_age_seconds{table}`: seconds since the table's current snapshot was committed,
  from Lakekeeper's REST API (`snapshots=refs`: one snapshot, ~30 ms). Silver commits every
  minute while data flows, so its age grows when storage, Spark or the catalog stops.
- `gold_build_failures_1h` and `daily_job_failures_24h`: failed Airflow runs, from Airflow's
  database (build_gold retries once, so a failed run already failed twice).
- `container_crashes{container}`: restarts since the last run. A crash restarts the same
  container (Docker's restart count rises); a deploy creates a new one (new id), not a crash.

Each measurement is independent: one that cannot be taken is reported and the rest still go out.
"""

from __future__ import annotations

import json
import subprocess
import urllib.request
from pathlib import Path

LAKEKEEPER = "http://127.0.0.1:8181/catalog"
WAREHOUSE = "railstream"
COMMIT_TABLES = ["bronze.trust_movement", "silver.trust_movement", "gold.punctuality_hourly"]
DAILY_DAGS = ("iceberg_maintenance", "quality_checks", "refresh_corpus")
WATCHED_CONTAINERS = [
    "railstream-spark-bronze-1",
    "railstream-spark-silver-1",
    "railstream-spark-connect-1",
    "railstream-airflow-1",
    "railstream-seaweedfs-1",
    "railstream-redpanda-1",
    "railstream-lakekeeper-1",
    "railstream-postgres-1",
]
STATE = Path.home() / ".cache" / "railstream" / "restart_counts.json"
FAILURES_SQL = (
    "SELECT dag_id, count(*) FROM dag_run WHERE state = 'failed' AND ("
    "(dag_id = 'build_gold' AND end_date > now() - interval '1 hour') OR "
    "(dag_id <> 'build_gold' AND end_date > now() - interval '24 hours')) GROUP BY dag_id"
)


def snapshot_age_seconds(metadata: dict, now_s: float) -> float | None:
    """Seconds since the current snapshot was committed; None for a table with no snapshot."""
    current = metadata.get("current-snapshot-id")
    for snapshot in metadata.get("snapshots", []):
        if snapshot["snapshot-id"] == current:
            return max(0.0, now_s - snapshot["timestamp-ms"] / 1000)
    return None


def parse_failures(psql_output: str) -> tuple[int, int]:
    """(failed gold builds in the last hour, failed daily jobs in the last 24 h) from psql -tA."""
    gold = daily = 0
    for line in psql_output.strip().splitlines():
        dag_id, _, count = line.partition("|")
        if dag_id == "build_gold":
            gold += int(count)
        elif dag_id in DAILY_DAGS:
            daily += int(count)
    return gold, daily


def crashes_since(previous: dict, current: dict) -> dict[str, int]:
    """Crash restarts per container; each maps container -> [container id, restart count]."""
    crashes = {}
    for name, (container_id, count) in current.items():
        before = previous.get(name)
        same_container = before is not None and before[0] == container_id
        crashes[name] = max(0, count - before[1]) if same_container else 0
    return crashes


def _get_json(url: str) -> dict:
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.loads(response.read())


def commit_ages(now_s: float, base: str = LAKEKEEPER) -> dict[str, float]:
    prefix = _get_json(f"{base}/v1/config?warehouse={WAREHOUSE}")["defaults"]["prefix"]
    ages = {}
    for table in COMMIT_TABLES:
        namespace, name = table.split(".")
        url = f"{base}/v1/{prefix}/namespaces/{namespace}/tables/{name}?snapshots=refs"
        age = snapshot_age_seconds(_get_json(url)["metadata"], now_s)
        if age is not None:
            ages[table] = age
    return ages


def airflow_failures() -> tuple[int, int]:
    command = ["docker", "exec", "railstream-postgres-1", "psql", "-U", "airflow", "-d", "airflow"]
    result = subprocess.run(
        [*command, "-tAc", FAILURES_SQL], check=True, capture_output=True, text=True, timeout=20
    )
    return parse_failures(result.stdout)


def container_crashes(state_path: Path = STATE) -> dict[str, int]:
    # A container that does not exist is reported on stderr; the others still print.
    result = subprocess.run(
        [
            "docker",
            "inspect",
            "--format",
            "{{.Name}} {{.Id}} {{.RestartCount}}",
            *WATCHED_CONTAINERS,
        ],
        capture_output=True,
        text=True,
        timeout=20,
    )
    current = {}
    for line in result.stdout.splitlines():
        name, container_id, count = line.split()
        current[name.lstrip("/")] = [container_id, int(count)]
    previous = json.loads(state_path.read_text()) if state_path.exists() else {}
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(current))
    return crashes_since(previous, current)


def health_measurements(now_s: float, host: str) -> tuple[list[tuple[str, float, dict]], list[str]]:
    """(name, value, dimensions) per metric, plus the measurements that could not be taken."""
    measurements: list[tuple[str, float, dict]] = []
    errors: list[str] = []
    try:
        for table, age in commit_ages(now_s).items():
            measurements.append(("table_commit_age_seconds", age, {"table": table}))
    except Exception as exc:  # catalog down: silver stops too, and gold failures alarm within 1 h
        errors.append(f"table commit ages: {exc}")
    try:
        gold, daily = airflow_failures()
        measurements.append(("gold_build_failures_1h", float(gold), {"host": host}))
        measurements.append(("daily_job_failures_24h", float(daily), {"host": host}))
    except Exception as exc:
        errors.append(f"airflow failures: {exc}")
    try:
        for name, count in container_crashes().items():
            measurements.append(("container_crashes", float(count), {"container": name}))
    except Exception as exc:
        errors.append(f"container crashes: {exc}")
    return measurements, errors

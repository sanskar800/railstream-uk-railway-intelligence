"""The system status file (task 12c.4): what the minute job sees, for the app's status page.

The API container cannot see Docker, Airflow's database, Kafka or Oracle Monitoring, and should
not: it will face the internet. The minute job (ops/feed_age.py, systemd on the processing VM)
already measures all of that for Oracle Monitoring, so it also writes what it measured to
`data/status/` in the checkout, which Compose mounts read-only into the API:

- `status.json`: the latest measurements, the scheduled jobs' runs, containers, alarm states.
- `history.json`: one sample a minute for 24 hours (feed and table commit ages, disk).

Files are replaced atomically (write, then rename), so the API never reads half a file. Writing
the status never stops the metrics from being published: feed_age.py calls it last, guarded.
"""

from __future__ import annotations

import json
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path

STATUS_DIR = Path(os.environ.get("RAILSTREAM_STATUS_DIR", "data/status"))
HISTORY_S = 24 * 3600
DAGS = ("build_gold", "iceberg_maintenance", "quality_checks", "refresh_corpus")
DAG_DAYS = 7
HISTORY_TABLES = ("bronze.trust_movement", "silver.trust_movement", "gold.punctuality_hourly")
PROJECT_LABEL = "com.docker.compose.project=railstream"

_dags = ", ".join(f"'{d}'" for d in DAGS)
LATEST_RUNS_SQL = (
    "SELECT DISTINCT ON (dag_id) dag_id, state, start_date, end_date FROM dag_run "
    f"WHERE dag_id IN ({_dags}) ORDER BY dag_id, start_date DESC NULLS LAST"
)
LAST_SUCCESS_SQL = (
    "SELECT dag_id, max(end_date) FROM dag_run "
    f"WHERE dag_id IN ({_dags}) AND state = 'success' GROUP BY dag_id"
)
RUNS_PER_DAY_SQL = (
    "SELECT dag_id, start_date::date, sum((state = 'success')::int), sum((state = 'failed')::int) "
    f"FROM dag_run WHERE dag_id IN ({_dags}) AND start_date >= current_date - {DAG_DAYS - 1} "
    "GROUP BY 1, 2 ORDER BY 1, 2"
)
CONTAINER_FORMAT = (
    '{{index .Config.Labels "com.docker.compose.service"}}|{{.State.Status}}|'
    "{{if .State.Health}}{{.State.Health.Status}}{{end}}|{{.State.ExitCode}}|"
    '{{.RestartCount}}|{{.State.StartedAt}}|{{index .Config.Labels "com.docker.compose.oneoff"}}'
)


def rows(psql_output: str) -> list[list[str]]:
    """psql -tA output: one row per line, columns separated by |."""
    return [line.split("|") for line in psql_output.strip().splitlines() if line]


def iso(timestamp: str | None) -> str | None:
    """Postgres '2026-12-12 22:30:00.17+00' -> ISO 8601 (None stays None)."""
    if not timestamp:
        return None
    return datetime.fromisoformat(timestamp.replace(" ", "T")).isoformat()


def dag_summary(latest: str, last_success: str, per_day: str) -> list[dict]:
    """Each scheduled job: its latest run, its last success, and runs per day for a week."""
    latest_by_dag = {r[0]: r for r in rows(latest)}
    success_by_dag = {r[0]: r[1] for r in rows(last_success)}
    days: dict[str, list[dict]] = {}
    for dag_id, day, ok, failed in rows(per_day):
        days.setdefault(dag_id, []).append({"day": day, "ok": int(ok), "failed": int(failed)})
    summary = []
    for dag_id in DAGS:
        run = latest_by_dag.get(dag_id)
        start, end = (iso(run[2]), iso(run[3])) if run else (None, None)
        duration = (
            round((datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds())
            if start and end
            else None
        )
        summary.append(
            {
                "dag_id": dag_id,
                "state": run[1] if run else None,
                "started_at": start,
                "ended_at": end,
                "duration_s": duration,
                "last_success_at": iso(success_by_dag.get(dag_id)),
                "days": days.get(dag_id, []),
            }
        )
    return summary


def parse_containers(inspect_output: str) -> list[dict]:
    """The Compose services' containers (one-off `compose run` containers left out)."""
    containers = []
    for line in inspect_output.strip().splitlines():
        service, state, health, exit_code, restarts, started, oneoff = line.split("|")
        if oneoff == "True" or not service:
            continue
        containers.append(
            {
                "service": service,
                "state": state,
                "health": health or None,
                "exit_code": int(exit_code),
                "restarts": int(restarts),
                "started_at": started,
            }
        )
    return sorted(containers, key=lambda c: c["service"])


def append_history(history: list[list], sample: list, now_s: float) -> list[list]:
    """Add one sample `[unix time, ...]`; keep the last 24 hours."""
    return [h for h in history if h[0] > now_s - HISTORY_S] + [sample]


def write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, separators=(",", ":")))
    os.replace(tmp, path)  # atomic: a reader sees the old file or the new one


def psql(sql: str) -> str:
    command = ["docker", "exec", "railstream-postgres-1", "psql", "-U", "airflow", "-d", "airflow"]
    return subprocess.run(
        [*command, "-tAc", sql], check=True, capture_output=True, text=True, timeout=20
    ).stdout


def scheduled_jobs() -> list[dict]:
    return dag_summary(psql(LATEST_RUNS_SQL), psql(LAST_SUCCESS_SQL), psql(RUNS_PER_DAY_SQL))


def containers() -> list[dict]:
    ids = subprocess.run(
        ["docker", "ps", "-aq", "--filter", f"label={PROJECT_LABEL}"],
        check=True, capture_output=True, text=True, timeout=20,
    ).stdout.split()  # fmt: skip
    if not ids:
        return []
    result = subprocess.run(
        ["docker", "inspect", "--format", CONTAINER_FORMAT, *ids],
        check=True, capture_output=True, text=True, timeout=20,
    )  # fmt: skip
    return parse_containers(result.stdout)


def alarms(meta: dict | None) -> dict:
    """Oracle Monitoring alarm states. Needs `read alarms` for the VM's dynamic group; without
    it the page says the states cannot be read rather than guessing them."""
    if meta is None:
        return {"readable": False, "reason": "not measured (dry run)"}
    import oci

    try:
        signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
        client = oci.monitoring.MonitoringClient(
            config={},
            signer=signer,
            service_endpoint=f"https://telemetry.{meta['canonicalRegionName']}.oraclecloud.com",
        )
        states = client.list_alarms_status(compartment_id=meta["compartmentId"]).data
    except oci.exceptions.ServiceError as exc:
        reason = (
            "no permission to read alarms (policy railstream-metrics)"
            if exc.status in (401, 403, 404)
            else f"Oracle Monitoring answered {exc.status}"
        )
        return {"readable": False, "reason": reason}
    return {
        "readable": True,
        "items": [
            {
                "name": a.display_name,
                "status": a.status,  # FIRING, OK, SUSPENDED
                "severity": a.severity,
                "since": a.timestamp_triggered.isoformat() if a.timestamp_triggered else None,
            }
            for a in states
        ],
    }


def write_status(
    now: datetime,
    *,
    feed_age_s: float | None,
    feed_error: str | None,
    disk_used_pct: float,
    measurements: list[tuple[str, float, dict]],
    errors: list[str],
    meta: dict | None,
    status_dir: Path = STATUS_DIR,
) -> None:
    errors = list(errors)
    commit_ages = {
        d["table"]: round(v, 1) for n, v, d in measurements if n == "table_commit_age_seconds"
    }
    counts = {n: int(v) for n, v, _ in measurements if n.endswith(("_1h", "_24h"))}

    def measured(name: str, measure, fallback):
        try:
            return measure()
        except Exception as exc:  # each part independent, like the metrics
            errors.append(f"{name}: {exc}")
            return fallback

    status = {
        "measured_at": now.astimezone(UTC).isoformat(),
        "feed": {"topic": "raw.trust.movement", "age_s": feed_age_s, "error": feed_error},
        "disk_used_pct": round(disk_used_pct, 1),
        "commit_age_s": commit_ages,
        "gold_build_failures_1h": counts.get("gold_build_failures_1h"),
        "daily_job_failures_24h": counts.get("daily_job_failures_24h"),
        "jobs": measured("scheduled jobs", scheduled_jobs, []),
        "containers": measured("containers", containers, []),
        "alarms": measured("alarms", lambda: alarms(meta), {"readable": False, "reason": "error"}),
        "errors": errors,
    }
    write_json(status_dir / "status.json", status)

    history_path = status_dir / "history.json"
    try:
        history = json.loads(history_path.read_text())
    except (OSError, ValueError):
        history = []
    sample = [
        round(now.timestamp()),
        None if feed_age_s is None else round(feed_age_s, 1),
        *[commit_ages.get(t) for t in HISTORY_TABLES],
        round(disk_used_pct, 1),
    ]
    write_json(history_path, append_history(history, sample, now.timestamp()))

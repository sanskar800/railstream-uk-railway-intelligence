"""System status (task 12c.4): is each layer fresh, did the checks and jobs pass, is anything
alarming? For the app's /status page.

Two sources:
- The minute job's file (ops/status.py), mounted read-only: feed age, table commit ages, disk,
  scheduled jobs, containers, Oracle alarm states, 24 h history. If the file stops changing, the
  monitoring itself is down, and the page says so instead of showing old numbers as current.
- The lake, through the API's own DuckDB: what gold contains (its newest event), the latest
  quality checks (`ops.quality_checks`) and maintenance runs (`ops.maintenance_runs`).

Thresholds come from each layer's schedule (docs/metrics.md §8b): a layer is `ok` within its
normal rhythm, `late` past it, `down` well past it.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

OPS = "lake.ops"
GOLD = "lake.gold.punctuality_hourly"
MONITOR_LATE_S = 180  # the job runs every minute; 3 minutes without a new file = not reporting
HISTORY_BUCKET_S = 300  # 24 h of minutes sent as 5-minute maxima: 288 points, the worst kept
QUALITY_RUNS = 14

# (key, label, what it means, ok up to, late up to) in seconds; above `late` it is `down`.
LAYERS = [
    ("feed", "Feed", "Newest message in Kafka (raw.trust.movement)", 120, 600),
    ("bronze", "Bronze", "Last commit; streams every minute", 300, 900),
    ("silver", "Silver", "Last commit; streams every minute", 300, 900),
    # Gold builds every 15 min (~5 min each) and pauses 03:00-03:59 UTC for maintenance.
    ("gold", "Gold", "Last build commit; every 15 minutes", 1800, 5400),
    ("end_to_end", "End to end", "Newest report included in gold", 1800, 5400),
]
COMMIT_TABLES = {
    "bronze": "bronze.trust_movement",
    "silver": "silver.trust_movement",
    "gold": "gold.punctuality_hourly",
}


def read_json(path: Path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def state_for(age_s: float | None, ok_s: float, late_s: float) -> str:
    if age_s is None:
        return "unknown"
    return "ok" if age_s <= ok_s else "late" if age_s <= late_s else "down"


def layers(host: dict | None, host_age_s: float | None, gold_latest: str | None, now: datetime):
    """Freshness per layer. Ages from the job's file are aged by the file's own age, so a stale
    file can only make a layer look older, never fresher."""
    stale = 0.0 if host_age_s is None else host_age_s
    ages: dict[str, float | None] = {k: None for k, *_ in LAYERS}
    if host:
        feed_age = host.get("feed", {}).get("age_s")
        ages["feed"] = None if feed_age is None else feed_age + stale
        for key, table in COMMIT_TABLES.items():
            age = host.get("commit_age_s", {}).get(table)
            ages[key] = None if age is None else age + stale
    if gold_latest:
        ages["end_to_end"] = max(0.0, (now - datetime.fromisoformat(gold_latest)).total_seconds())
    return [
        {"key": key, "label": label, "meaning": meaning, "age_s": _round(ages[key]),
         "ok_s": ok, "late_s": late, "state": state_for(ages[key], ok, late)}
        for key, label, meaning, ok, late in LAYERS
    ]  # fmt: skip


def _round(value: float | None) -> float | None:
    return None if value is None else round(value, 1)


def history(samples: list[list] | None) -> dict:
    """5-minute maxima (the worst minute shows) of [t, feed, bronze, silver, gold, disk]."""
    buckets: dict[int, list] = {}
    for sample in samples or []:
        t = sample[0] - sample[0] % HISTORY_BUCKET_S
        bucket = buckets.setdefault(t, [t, None, None, None, None, None])
        for i, value in enumerate(sample[1:], start=1):
            if value is not None and (bucket[i] is None or value > bucket[i]):
                bucket[i] = value
    points = [buckets[t] for t in sorted(buckets)]
    return {
        "bucket_s": HISTORY_BUCKET_S,
        "t": [p[0] for p in points],
        "feed": [p[1] for p in points],
        "bronze": [p[2] for p in points],
        "silver": [p[3] for p in points],
        "gold": [p[4] for p in points],
        "disk": [p[5] for p in points],
    }


def quality(q) -> dict:
    """The latest quality run, check by check, and how many passed in the runs before it."""
    runs = q(
        f"SELECT run_at, any_value(checked_day) AS checked_day, count(*) AS checks, "
        f"count(*) FILTER (WHERE passed) AS passed FROM {OPS}.quality_checks "
        f"GROUP BY run_at ORDER BY run_at DESC LIMIT {QUALITY_RUNS}"
    )
    if not runs:
        return {"latest": None, "checks": [], "runs": []}
    checks = q(
        f"SELECT table_name, check_name, description, passed, value, rule "
        f"FROM {OPS}.quality_checks WHERE run_at = ? ORDER BY passed, table_name, check_name",
        [runs[0]["run_at"]],
    )
    return {"latest": runs[0], "checks": checks, "runs": list(reversed(runs))}


def maintenance(q) -> dict:
    """The latest night's maintenance, table by table (ADR-016/018 compaction)."""
    rows = q(
        f"SELECT table_name, started_at, duration_s, data_files_before, data_files_after, "
        f"delete_files_before, delete_files_after, snapshots_before, snapshots_after, "
        f"data_bytes_before, data_bytes_after FROM {OPS}.maintenance_runs "
        f"WHERE started_at >= (SELECT max(started_at) FROM {OPS}.maintenance_runs) "
        f"- INTERVAL 6 HOUR ORDER BY started_at"
    )
    return {"started_at": rows[0]["started_at"] if rows else None, "tables": rows}


def gold_latest_received(q) -> str | None:
    # Recent days only: Iceberg's file statistics let DuckDB skip the rest (18.8 s -> ~2 s cold
    # under load on the VM). The newest event is always in today's or yesterday's rows.
    rows = q(
        f"SELECT max(latest_received_at) AS latest FROM {GOLD} WHERE local_date >= current_date - 1"
    )
    return rows[0]["latest"] if rows else None


def overall(layer_list: list[dict], host: dict | None, host_age_s: float | None, checks: dict):
    """One headline, with the reasons behind it."""
    problems: list[dict] = []
    if host is None or host_age_s is None or host_age_s > MONITOR_LATE_S:
        problems.append({"level": "down", "text": "The monitoring job is not reporting."})
    for layer in layer_list:
        if layer["state"] in ("late", "down"):
            problems.append({"level": layer["state"], "text": f"{layer['label']} is behind."})
    failed = [c for c in checks.get("checks", []) if not c["passed"]]
    if failed:
        names = ", ".join(c["check_name"] for c in failed)
        problems.append({"level": "late", "text": f"Quality checks failed: {names}."})
    for alarm in (host or {}).get("alarms", {}).get("items", []):
        if alarm["status"] == "FIRING":
            problems.append({"level": "down", "text": f"Alarm firing: {alarm['name']}."})
    for job in (host or {}).get("jobs", []):
        if job["state"] == "failed":
            problems.append({"level": "late", "text": f"Last {job['dag_id']} run failed."})
    for c in (host or {}).get("containers", []):
        if c["health"] == "unhealthy" or (c["state"] != "running" and c["exit_code"] != 0):
            problems.append({"level": "down", "text": f"Container {c['service']} is unhealthy."})
    if host is not None and (host.get("disk_used_pct") or 0) >= 85:
        problems.append({"level": "late", "text": f"Disk {host['disk_used_pct']} % full."})
    level = (
        "down" if any(p["level"] == "down" for p in problems)
        else "late" if problems else "ok"
    )  # fmt: skip
    return {"state": level, "problems": problems}


# The lake parts: change daily (checks, maintenance) or per gold build (freshness). The API
# caches and warms them on their own TTLs; the minute file is read on every refresh.
LAKE_PARTS = {"quality": quality, "maintenance": maintenance, "gold_latest": gold_latest_received}


def status(q, status_dir: Path, now: datetime | None = None, through=None) -> dict:
    """`through(name, read)` returns a lake part (the API passes its cache); default: read now."""
    now = now or datetime.now(UTC)
    through = through or (lambda _name, read: read(q))
    path = status_dir / "status.json"
    host = read_json(path)
    host_age_s = None
    if host is not None:
        host_age_s = max(0.0, (now - datetime.fromisoformat(host["measured_at"])).total_seconds())
    lake_ok = True

    def from_lake(read, fallback):
        nonlocal lake_ok
        name = next(k for k, v in LAKE_PARTS.items() if v is read)
        try:
            return through(name, read)
        except Exception:  # the page must still show the host's view when the lake is down
            lake_ok = False
            return fallback

    checks = from_lake(quality, {"latest": None, "checks": [], "runs": []})
    layer_list = layers(host, host_age_s, from_lake(gold_latest_received, None), now)
    headline = overall(layer_list, host, host_age_s, checks)
    if not lake_ok:
        headline["state"] = "down"
        headline["problems"].insert(0, {"level": "down", "text": "The lakehouse cannot be read."})
    return {
        "now": now.isoformat(),
        "overall": headline,
        "lake_readable": lake_ok,
        "monitor": {
            "measured_at": host["measured_at"] if host else None,
            "age_s": _round(host_age_s),
            "reporting": host_age_s is not None and host_age_s <= MONITOR_LATE_S,
            # What could not be measured: the part's name only (no hosts or paths in public).
            "errors": [e.split(":", 1)[0] for e in (host or {}).get("errors", [])],
        },
        "layers": layer_list,
        "disk_used_pct": (host or {}).get("disk_used_pct"),
        "jobs": (host or {}).get("jobs", []),
        "containers": (host or {}).get("containers", []),
        "alarms": (host or {}).get("alarms", {"readable": False, "reason": "no status file"}),
        "quality": checks,
        "maintenance": from_lake(maintenance, {"started_at": None, "tables": []}),
        "history": history(read_json(status_dir / "history.json")),
    }

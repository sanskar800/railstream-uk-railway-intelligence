"""Run the replay benchmark on the processing VM (task 13.1; method in docs/metrics.md §11).

    uv run python -m bench.run                 the measured run: pauses the live streaming jobs
    uv run python -m bench.run --rehearsal     ~10 min on small windows, next to the live jobs

The streaming path runs exactly as in production (same image, triggers, batch caps and memory),
but on its own topic, tables and checkpoints: bench.trust.movement -> bench_bronze -> bench_silver.
During the measured run the live bronze and silver jobs and the gold builds are paused, because
the VM cannot hold two copies of the streaming jobs; nothing is lost (Kafka keeps 7 days and the
live jobs resume from their checkpoints). Whatever happens, `finally` removes the benchmark's
topics, tables and checkpoints and restarts the live jobs.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import signal
import subprocess
import tempfile
import threading
import time
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path

from dotenv import dotenv_values

from bench import metrics
from bench.scenarios import PLAN, REHEARSAL, Scenario, days_needed
from ingest.replay.replay import Pacer, missing_hours, read_frames, replay
from ingest.stream.producer import TrustProducer

log = logging.getLogger("bench")
ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ["docker", "compose", "--env-file", ".env", "-f", "infra/compose/compose.yaml"]
TOPIC, DLQ = "bench.trust.movement", "bench.dlq.trust.movement"
BRONZE, SILVER = "bench_bronze.trust_movement", "bench_silver.trust_movement"
CONTAINERS = {"bronze": "railstream-bench-bronze", "silver": "railstream-bench-silver"}
KAFKA = "127.0.0.1:19092"
SAMPLE_EVERY_S = 10
CAUGHT_UP_MARGIN_S = 60  # silver shows the window's last minute: the end of a feed is quiet
GOLD_WAIT_S = 1800  # a full gold build takes minutes; never start the run beside one
BATCH_LINE = re.compile(
    r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+ INFO (bronze|silver) batch (\d+): (\d+) rows in "
    r"([\d.]+)s"
)


def sh(args: list[str], check: bool = True, quiet: bool = False) -> str:
    result = subprocess.run(args, cwd=ROOT, capture_output=True, text=True)
    if check and result.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} failed: {result.stderr.strip()[-800:]}")
    if not quiet:
        log.info("$ %s", " ".join(args))
    return result.stdout


# --- live pipeline ---------------------------------------------------------------------------


def gold_schedule(action: str) -> None:
    sh(["docker", "exec", "railstream-airflow-1", "airflow", "dags", action, "build_gold"])


def gold_runs_active() -> int:
    """build_gold runs queued or running."""
    active = 0
    for state in ("queued", "running"):
        out = sh(["docker", "exec", "railstream-airflow-1", "airflow", "dags", "list-runs",
                  "build_gold", "--state", state, "-o", "json"], quiet=True)  # fmt: skip
        active += len(json.loads(out[out.find("[") :] if "[" in out else "[]"))
    return active


def pause_live() -> None:
    """Pause gold builds between two runs, then stop the live streams.

    A paused DAG starts no further tasks, even in a run already under way: that run then never
    ends (findings F51). So wait for idle first, pause, and check that no run slipped in between.
    Live streaming stops last: a failed wait costs it nothing.
    """
    deadline = time.monotonic() + GOLD_WAIT_S
    while time.monotonic() < deadline:
        if active := gold_runs_active():
            log.info("waiting for %d gold build(s) to finish", active)
            time.sleep(20)
            continue
        gold_schedule("pause")
        if not gold_runs_active():
            sh([*COMPOSE, "--profile", "stream", "stop", "spark-bronze", "spark-silver"])
            return
        log.info("a gold build started just before the pause: letting it finish")
        gold_schedule("unpause")
    raise RuntimeError(f"no gap between gold builds in {GOLD_WAIT_S}s")


def resume_live() -> None:
    sh([*COMPOSE, "--profile", "stream", "up", "-d", "spark-bronze", "spark-silver"])
    gold_schedule("unpause")


# --- benchmark resources ---------------------------------------------------------------------


def topics(create: bool) -> None:
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": KAFKA})
    if create:  # as the live topic: 3 partitions; kept one day
        specs = [NewTopic(TOPIC, 3, 1, config={"retention.ms": "86400000"}), NewTopic(DLQ, 1, 1)]
        for future in admin.create_topics(specs).values():
            future.result()
        return
    for name, future in admin.delete_topics([TOPIC, DLQ]).items():
        try:
            future.result()
        except KafkaException:  # not there
            log.info("topic %s: nothing to delete", name)


def remove_bench_jobs() -> None:
    for name in CONTAINERS.values():
        sh(["docker", "rm", "-f", name], check=False, quiet=True)


def cleanup_lake() -> None:
    """Drop the benchmark namespaces and checkpoints (in the Spark image, bench/cleanup.py)."""
    out = sh([
        *COMPOSE, "--profile", "stream", "run", "--rm", "--no-deps", "-e", "PYTHONPATH=/app",
        "-v", f"{ROOT / 'bench'}:/app/bench:ro", "spark-silver", "python", "-m", "bench.cleanup",
    ])  # fmt: skip
    log.info("%s", next((ln for ln in out.splitlines() if ln.startswith("BENCH_CLEANUP")), out))


def start_jobs(driver_memory: dict[str, str]) -> None:
    def run(service: str, name: str, args: list[str]) -> None:
        memory = (
            ["-e", f"SPARK_DRIVER_MEMORY={driver_memory[name]}"] if name in driver_memory else []
        )
        sh([*COMPOSE, "--profile", "stream", "run", "-d", "--no-deps", "--name", CONTAINERS[name],
            *memory, service, "python", "-m", f"streaming.{name}", *args])  # fmt: skip

    run("spark-bronze", "bronze", [
        "--topic", TOPIC, "--table", BRONZE,
        "--checkpoint", "/checkpoints/bench_bronze_trust_movement",
    ])  # fmt: skip
    wait_for_log("bronze", "query started", 300)
    run("spark-silver", "silver", [
        "--source", BRONZE, "--namespace", "bench_silver", "--dlq-topic", DLQ,
        "--checkpoint", "/checkpoints/bench_silver_trust_movement",
    ])  # fmt: skip
    wait_for_log("silver", "query started", 300)


def container_log(name: str) -> str:
    """A container's log; Python logging writes to stderr, so both streams."""
    result = subprocess.run(["docker", "logs", name], capture_output=True, text=True)
    return result.stdout + result.stderr


def wait_for_log(name: str, text: str, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if text in container_log(CONTAINERS[name]):
            return
        state = sh(["docker", "inspect", "-f", "{{.State.Status}}", CONTAINERS[name]], False, True)
        if state.strip() not in ("running", "created"):
            raise RuntimeError(f"{name} job is {state.strip()}")
        time.sleep(5)
    raise TimeoutError(f"{name} job did not log {text!r} within {timeout_s:.0f}s")


def batch_lines() -> list[dict]:
    """Per micro-batch: when it finished (log time), rows and duration, from the jobs' logs."""
    batches = []
    for name, container in CONTAINERS.items():
        for line in container_log(container).splitlines():
            m = BATCH_LINE.match(line)
            if m and m.group(2) == name:
                batches.append({
                    "job": name,
                    "logged_at": datetime.fromisoformat(m.group(1)).replace(tzinfo=UTC),
                    "batch_id": int(m.group(3)),
                    "rows": int(m.group(4)),
                    "duration_s": float(m.group(5)),
                })  # fmt: skip
    return batches


# --- measuring -------------------------------------------------------------------------------


def lake() -> object:
    """DuckDB on the lake from the VM host, read-only (the API's viewer key)."""
    import duckdb

    from serve.lake import open_lake

    duckdb.execute("INSTALL iceberg; INSTALL httpfs; INSTALL icu")  # once per host; then cached
    env = {k: v for k, v in dotenv_values(ROOT / ".env").items() if v is not None}
    env.update(CATALOG_URI="http://127.0.0.1:8181/catalog", S3_ENDPOINT="127.0.0.1:8333")
    return open_lake(env, "512MB", threads=1)


def aware(ts: datetime | None) -> datetime | None:
    return ts.replace(tzinfo=UTC) if ts is not None and ts.tzinfo is None else ts


def sample(db, scenario: Scenario) -> metrics.Sample:
    window = [scenario.start, scenario.end]
    bronze = db.execute(
        f"SELECT count(*), max(kafka_ts) FROM lake.{BRONZE} "
        "WHERE received_at >= ? AND received_at < ?",
        window,
    ).fetchone()
    silver = db.execute(
        f"SELECT max(received_at) FROM lake.{SILVER} WHERE received_at >= ? AND received_at < ?",
        window,
    ).fetchone()
    return metrics.Sample(datetime.now(UTC), bronze[0], aware(bronze[1]), aware(silver[0]))


def run_scenario(db, scenario: Scenario, raw: Path) -> tuple[dict, list[dict]]:
    log.info("scenario %s: %s .. %s at %s", scenario.name, scenario.start, scenario.end,
             f"{scenario.speed:g}x" if scenario.speed else "max speed")  # fmt: skip
    produce = metrics.ProduceLog()
    samples: list[metrics.Sample] = []
    sending, done = threading.Event(), threading.Event()
    sending.set()
    state: dict = {"bronze": None, "silver": None, "replay_end": None, "last": None}

    def poll() -> None:
        while not done.is_set():
            try:
                s = sample(db, scenario)
                samples.append(s)
                now, total = s.t, produce.total
                if not sending.is_set() and total:
                    if state["bronze"] is None and s.bronze_rows >= total:
                        state["bronze"] = now
                    last = state["last"]
                    if (
                        state["silver"] is None
                        and s.silver_newest
                        and (last - s.silver_newest).total_seconds() <= CAUGHT_UP_MARGIN_S
                    ):
                        state["silver"] = now
                    if state["bronze"] and state["silver"]:
                        done.set()
                        return
                    if (now - state["replay_end"]).total_seconds() > scenario.drain_timeout_s:
                        log.warning("%s: not caught up %ss after the replay", scenario.name,
                                    scenario.drain_timeout_s)  # fmt: skip
                        done.set()
                        return
            except Exception:  # one failed sample must not end the run
                log.exception("sample failed")
            done.wait(SAMPLE_EVERY_S)

    poller = threading.Thread(target=poll, name="sampler", daemon=True)
    poller.start()
    producer = TrustProducer.connect(KAFKA, source="replay", topic=TOPIC)
    try:
        stats = replay(
            read_frames(raw, scenario.start, scenario.end),
            producer,
            Pacer(scenario.speed),
            on_frame=lambda frame, n: produce.add(frame.received_at, datetime.now(UTC), n),
        )
    finally:
        undelivered = producer.flush(120)
    p = producer.take_stats()
    if p.failed or undelivered:
        raise RuntimeError(f"{scenario.name}: {p.failed} failed, {undelivered} undelivered")
    state["replay_end"], state["last"] = datetime.now(UTC), stats.last
    sending.clear()
    log.info("%s: replay sent %d messages; waiting for the jobs", scenario.name, produce.total)
    poller.join()

    rows = metrics.freshness(samples, produce)
    summary = metrics.summarise(
        scenario.name, scenario.speed, scenario.feed_s, produce, rows, state["replay_end"],
        stats.last, state["silver"], state["bronze"],
    )  # fmt: skip
    log.info("%s: %s", scenario.name, json.dumps(summary, default=str))
    return summary, [{"scenario": scenario.name, **r} for r in rows]


# --- output ----------------------------------------------------------------------------------


def write_parquet(rows: list[dict], path: Path) -> None:
    import duckdb

    if not rows:
        return
    with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as fh:
        for r in rows:
            fh.write(json.dumps(r, default=lambda v: v.isoformat()) + "\n")
    try:
        duckdb.sql(f"COPY (SELECT * FROM read_json_auto('{fh.name}')) TO '{path}' (FORMAT parquet)")
    finally:
        os.unlink(fh.name)


def setting() -> dict:
    """What the numbers depend on, kept with them."""
    return {
        "git_commit": sh(["git", "rev-parse", "--short", "HEAD"], quiet=True).strip(),
        "host_cpus": os.cpu_count(),
        "spark_image": sh(
            ["docker", "image", "inspect", "-f", "{{.Id}}", "railstream-spark:dev"], quiet=True
        ).strip()[7:19],
        "triggers": "1 minute (bronze and silver, as live)",
        "bronze_max_offsets_per_trigger": 200_000,
        "silver_max_rows_per_batch": 200_000,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rehearsal", action="store_true", help="small windows, live untouched")
    parser.add_argument("--raw", type=Path, default=ROOT / "data/bench/raw")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    for sig in (signal.SIGTERM, signal.SIGHUP):  # stopped or disconnected: still clean up
        signal.signal(sig, signal.default_int_handler)

    plan = REHEARSAL if args.rehearsal else PLAN
    for scenario in plan:
        missing = missing_hours(args.raw, scenario.start, scenario.end)
        if missing:
            raise SystemExit(
                f"missing capture hours for {scenario.name}: {missing} (make bench-fetch)"
            )
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    out = ROOT / ("results/_scratch/bench" if args.rehearsal else "results/bench") / run_id
    out.mkdir(parents=True, exist_ok=True)
    meta = {"run_id": run_id, "rehearsal": args.rehearsal, "days": days_needed(plan),
            "plan": [asdict(s) for s in plan], **setting()}  # fmt: skip
    # Next to the live jobs (rehearsal) the two copies must fit in memory together.
    memory = {"bronze": "768m", "silver": "1g"} if args.rehearsal else {}
    summaries, samples, paused = [], [], False

    remove_bench_jobs()
    topics(create=False)
    cleanup_lake()  # leftovers of an interrupted run
    try:
        if not args.rehearsal:
            paused = True  # before pausing: a failure part-way must still resume live
            pause_live()
            meta["live_paused_at"] = datetime.now(UTC).isoformat()
        topics(create=True)
        start_jobs(memory)
        db = lake()
        for scenario in plan:
            summary, rows = run_scenario(db, scenario, args.raw)
            summaries.append(summary)
            samples.extend(rows)
    finally:
        # Each step on its own: a failure in one must never keep the live jobs stopped.
        def step(name, action):
            try:
                action()
            except BaseException:  # noqa: BLE001 (log it and go on to the next step)
                log.exception("clean-up step failed: %s", name)

        batches: list[dict] = []
        step("logs", lambda: batches.extend(batch_lines()))
        step("results", lambda: save(out, meta, summaries, samples, batches))
        step("bench jobs", remove_bench_jobs)  # frees their memory before live restarts
        if paused:
            step("resume live", resume_live)
            log.info("live jobs and gold builds resumed at %s", datetime.now(UTC).isoformat())
        step("topics", lambda: topics(create=False))
        step("lake", cleanup_lake)


def save(out: Path, meta: dict, summaries: list, samples: list, batches: list) -> None:
    write_parquet(summaries, out / "scenarios.parquet")
    write_parquet(samples, out / "samples.parquet")
    write_parquet(batches, out / "batches.parquet")
    meta.update(batches=len(batches), finished_at=datetime.now(UTC).isoformat())
    (out / "run.json").write_text(json.dumps(meta, indent=2, default=str) + "\n")
    log.info("results in %s", out)


if __name__ == "__main__":
    main()

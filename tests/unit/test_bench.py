"""Replay benchmark (Day 13): metrics, plan, log parsing and the generated report."""

# ruff: noqa: E501  (fixture rows and expected table lines read best on one line)

import json
from datetime import UTC, datetime, timedelta

import pytest

from bench import metrics, report, run
from bench.run import BATCH_LINE, write_parquet
from bench.scenarios import PLAN, REHEARSAL, days_needed, total_minutes

T0 = datetime(2026, 12, 14, 21, 0, tzinfo=UTC)
R0 = datetime(2026, 12, 9, 8, 0, tzinfo=UTC)


def log_at(speed: float, frames: int = 10, every_s: float = 60, per_frame: int = 30):
    """A replay of `frames` frames received `every_s` apart, sent at `speed`."""
    log = metrics.ProduceLog()
    for i in range(frames):
        log.add(R0 + timedelta(seconds=i * every_s), T0 + timedelta(seconds=i * every_s / speed),
                per_frame)  # fmt: skip
    return log


def test_produce_log_maps_receive_time_to_produce_time_and_counts():
    log = log_at(10)  # a frame every 60 s of feed = every 6 s of wall time
    assert log.produced_at(R0 + timedelta(seconds=130)) == T0 + timedelta(seconds=12)
    assert log.produced_at(R0 - timedelta(seconds=1)) is None
    assert log.messages_by(T0 + timedelta(seconds=13)) == 90  # frames 0, 1, 2
    assert log.total == 300


def test_percentile_is_nearest_rank():
    values = list(range(1, 101))
    assert metrics.percentile(values, 50) == 50
    assert metrics.percentile(values, 95) == 95
    assert metrics.percentile([7], 95) == 7
    assert metrics.percentile([], 50) is None


def test_freshness_and_lag_per_sample():
    log = log_at(10)
    t = T0 + timedelta(seconds=40)
    s = metrics.Sample(t, bronze_rows=150, bronze_newest=T0 + timedelta(seconds=30),
                       silver_newest=R0 + timedelta(seconds=120))  # fmt: skip
    [row] = metrics.freshness([s], log)
    assert row["produced"] == 210  # frames 0..6 sent by T0 + 36 s
    assert row["lag_messages"] == 60
    assert row["bronze_freshness_s"] == 10
    assert row["silver_freshness_s"] == 28  # its newest frame was sent at T0 + 12 s


def test_summary_rates_and_times_real_time():
    log = log_at(10)  # 300 messages, sent over 54 s, covering 540 s of feed
    end = T0 + timedelta(seconds=54)
    rows = [
        {"t": T0 + timedelta(seconds=s), "lag_messages": lag, "bronze_freshness_s": b,
         "silver_freshness_s": f}
        for s, lag, b, f in [(10, 30, 20, 70), (30, 60, 25, 80), (50, 40, 30, 90), (80, 0, None, 60)]
    ]  # fmt: skip
    s = metrics.summarise("10x", 10, 540, log, rows, end, R0 + timedelta(seconds=540),
                          silver_caught_up=T0 + timedelta(seconds=90),
                          bronze_caught_up=T0 + timedelta(seconds=60))  # fmt: skip
    assert s["silver_freshness_p50_s"] == 80 and s["silver_freshness_p95_s"] == 90
    assert s["silver_freshness_at_replay_end_s"] == 90  # samples after the replay are drain
    assert s["lag_max_messages"] == 60
    assert s["bronze_msgs_per_s"] == 5 and round(s["silver_msgs_per_s"], 2) == 3.33
    assert s["silver_x_real_time"] == 6 and s["silver_drain_s"] == 36
    not_caught = metrics.summarise("x", 10, 540, log, rows, end, R0, None, None)
    assert not_caught["silver_caught_up"] is False and not_caught["silver_msgs_per_s"] is None


def test_plan_windows_never_overlap_and_paced_replays_take_15_minutes():
    windows = sorted((s.start, s.end) for s in PLAN + REHEARSAL)
    assert all(a[1] <= b[0] for a, b in zip(windows, windows[1:], strict=False))
    assert [s.replay_s for s in PLAN if s.speed] == [900, 900, 900]
    assert total_minutes(PLAN) == 45
    assert days_needed(PLAN) == ["2026-12-08", "2026-12-09"]


def test_batch_lines_are_parsed_from_the_jobs_logs():
    line = (
        "2026-12-14 14:23:28,361 INFO silver batch 32751: 1482 rows in 28.2s (53 rows/s); "
        'offsets {"version":1}'
    )
    m = BATCH_LINE.match(line)
    assert m and m.groups() == ("2026-12-14 14:23:28", "silver", "32751", "1482", "28.2")


def test_report_is_generated_from_the_parquet_files(tmp_path):
    run = tmp_path / "20261214T210000Z"
    run.mkdir()
    write_parquet(
        [
            {"scenario": "10x", "speed": 10.0, "messages": 115000, "feed_s": 9000.0,
             "replay_s": 900.0, "offered_msgs_per_s": 127.8, "bronze_freshness_p50_s": 35.0,
             "bronze_freshness_p95_s": 62.0, "silver_freshness_p50_s": 95.0,
             "silver_freshness_p95_s": 140.0, "silver_freshness_at_replay_end_s": 120.0,
             "lag_max_messages": 8000, "bronze_msgs_per_s": 120.0, "silver_msgs_per_s": 110.0,
             "silver_x_real_time": 8.6, "silver_drain_s": 75.0, "silver_caught_up": True},
            {"scenario": "max", "speed": 0.0, "messages": 560000, "feed_s": 43200.0,
             "replay_s": 40.0, "offered_msgs_per_s": 14000.0, "bronze_freshness_p50_s": None,
             "bronze_freshness_p95_s": None, "silver_freshness_p50_s": None,
             "silver_freshness_p95_s": None, "silver_freshness_at_replay_end_s": None,
             "lag_max_messages": 500000, "bronze_msgs_per_s": 2500.0, "silver_msgs_per_s": 700.0,
             "silver_x_real_time": 54.0, "silver_drain_s": 760.0, "silver_caught_up": True},
        ],
        run / "scenarios.parquet",
    )  # fmt: skip
    write_parquet(
        [  # 675,000 messages sent: bronze logs each once, silver twice (two branches, F19)
            {"job": "bronze", "logged_at": T0, "batch_id": 1, "rows": 675000, "duration_s": 50.0},
            {"job": "silver", "logged_at": T0, "batch_id": 1, "rows": 700000, "duration_s": 200.0},
            {"job": "silver", "logged_at": T0, "batch_id": 2, "rows": 650000, "duration_s": 300.0},
        ],
        run / "batches.parquet",
    )
    plan = [{"name": "10x"}, {"name": "max"}]
    (run / "run.json").write_text(json.dumps({
        "run_id": run.name, "git_commit": "abc1234", "spark_image": "0123456789ab", "host_cpus": 2,
        "triggers": "1 minute", "bronze_max_offsets_per_trigger": 200000,
        "silver_max_rows_per_batch": 200000, "days": ["2026-12-09"], "plan": plan,
        "live_paused_at": "2026-12-14T21:00:05+00:00",
    }))  # fmt: skip
    text = report.render(run)
    assert "Generated by `make report` from results/bench/20261214T210000Z/" in text
    assert (
        "| 10× | 115,000 | 127.8 msg/s | 35 s / 62 s | 95 s / 2.3 min | 2.0 min | 8,000 | 75 s after |"
        in text
    )
    assert "| 560,000 | 720.0 min | 2,500 msg/s | 700 msg/s | 54.0× |" in text
    assert "| bronze | 1 | 675,000 / 675,000 | 50.0 / 50.0 / 50.0 s | 13,500 |" in text
    assert "| silver | 2 | 337,500 / 350,000 | 250.0 / 295.0 / 300.0 s | 1,350 |" in text
    assert "silver: Spark counted 1,350,000 input rows for 675,000 messages sent" in text
    assert "bronze: Spark counted" not in text
    assert "paused for the run (from 2026-12-14 21:00 UTC)." in text
    assert report.newest_run(tmp_path) == run

    block = report.summary(run)
    assert "| 10× real time | 128 | 35 s / 62 s | 95 s / 2.3 min | 75 s after the replay |" in block
    assert "silver 700 msg/s, 54× real time." in block
    readme = tmp_path / "README.md"
    readme.write_text("# X\n\n<!-- bench:start -->\nTBD\n<!-- bench:end -->\n\n## Next\n")
    assert report.update_readme(readme, block)
    assert "TBD" not in readme.read_text() and readme.read_text().endswith("\n\n## Next\n")


def pausing(monkeypatch, active: list[int]) -> list[str]:
    """Run pause_live with gold_runs_active answering `active` in turn; return what it did."""
    did: list[str] = []
    answers = iter(active)
    monkeypatch.setattr(run, "gold_runs_active", lambda: next(answers))
    monkeypatch.setattr(run, "gold_schedule", did.append)
    monkeypatch.setattr(run, "sh", lambda args, **_: did.append("stop streams"))
    monkeypatch.setattr(run.time, "sleep", lambda s: did.append("wait"))
    run.pause_live()
    return did


def test_pause_waits_for_the_running_gold_build_before_pausing(monkeypatch):
    # Pausing first would freeze the build's next task, and the wait would never end (F51).
    assert pausing(monkeypatch, [1, 1, 0, 0]) == ["wait", "wait", "pause", "stop streams"]


def test_pause_lets_a_build_that_slipped_in_finish(monkeypatch):
    assert pausing(monkeypatch, [0, 1, 1, 0, 0]) == [
        "pause",
        "unpause",
        "wait",
        "pause",
        "stop streams",
    ]


def test_pause_gives_up_without_stopping_the_streams(monkeypatch):
    did: list[str] = []
    clock = iter(range(0, 10**6, 600))
    monkeypatch.setattr(run, "gold_runs_active", lambda: 1)
    monkeypatch.setattr(run, "sh", lambda args, **_: did.append("stop streams"))
    monkeypatch.setattr(run.time, "sleep", lambda s: None)
    monkeypatch.setattr(run.time, "monotonic", lambda: next(clock))
    with pytest.raises(RuntimeError, match="no gap between gold builds"):
        run.pause_live()
    assert did == []

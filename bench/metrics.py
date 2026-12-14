"""Benchmark metrics from what the run recorded (docs/metrics.md §11).

- Freshness (bronze, silver): at a sample time t, t minus the produce time of the newest
  message visible in that table. Bronze stores the Kafka produce time (kafka_ts); silver keeps
  the original receive time, which the replay's own log maps back to when it was produced.
- Lag: messages produced but not yet in bronze.
- Throughput: messages a layer took in per second of wall time, and how many times real time
  that is (feed seconds covered per wall second).
- Drain: from the end of the replay until silver shows the window's last minute.
"""

from __future__ import annotations

import bisect
from dataclasses import dataclass, field
from datetime import datetime


@dataclass
class ProduceLog:
    """When each replayed frame was produced: (receive time, produce wall time, messages)."""

    received: list[datetime] = field(default_factory=list)
    produced: list[datetime] = field(default_factory=list)
    cumulative: list[int] = field(default_factory=list)

    def add(self, received_at: datetime, produced_at: datetime, messages: int) -> None:
        self.received.append(received_at)
        self.produced.append(produced_at)
        self.cumulative.append((self.cumulative[-1] if self.cumulative else 0) + messages)

    def produced_at(self, received_at: datetime | None) -> datetime | None:
        """Produce time of the last frame received at or before `received_at`."""
        if received_at is None:
            return None
        i = bisect.bisect_right(self.received, received_at) - 1
        return self.produced[i] if i >= 0 else None

    def messages_by(self, wall: datetime) -> int:
        """Messages produced up to wall time `wall`."""
        i = bisect.bisect_right(self.produced, wall) - 1
        return self.cumulative[i] if i >= 0 else 0

    @property
    def total(self) -> int:
        return self.cumulative[-1] if self.cumulative else 0


def percentile(values: list[float], q: float) -> float | None:
    """Nearest-rank percentile (q in 0..100); None for no values."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, round(q / 100 * len(ordered) + 0.5 - 1e-9))
    return ordered[min(rank, len(ordered)) - 1]


@dataclass
class Sample:
    t: datetime
    bronze_rows: int  # rows of this scenario in bronze so far
    bronze_newest: datetime | None  # max kafka_ts visible
    silver_newest: datetime | None  # max received_at visible


def freshness(samples: list[Sample], log: ProduceLog) -> list[dict]:
    """Per sample: produced, lag and the two freshness values in seconds (None before data)."""
    rows = []
    for s in samples:
        silver_produced = log.produced_at(s.silver_newest)
        produced = log.messages_by(s.t)
        rows.append(
            {
                "t": s.t,
                "produced": produced,
                "bronze_rows": s.bronze_rows,
                "lag_messages": max(produced - s.bronze_rows, 0),
                "bronze_freshness_s": (s.t - s.bronze_newest).total_seconds()
                if s.bronze_newest
                else None,
                "silver_freshness_s": (s.t - silver_produced).total_seconds()
                if silver_produced
                else None,
            }
        )
    return rows


def summarise(
    name: str,
    speed: float,
    feed_s: float,
    log: ProduceLog,
    rows: list[dict],
    replay_end: datetime,
    window_last_received: datetime,
    silver_caught_up: datetime | None,
    bronze_caught_up: datetime | None,
) -> dict:
    """One scenario's results. Freshness percentiles use the samples taken while the replay was
    sending, from the first one with data: the steady state, not the drain afterwards."""
    start = log.produced[0] if log.produced else replay_end
    during = [r for r in rows if r["t"] <= replay_end]
    bronze_f = [r["bronze_freshness_s"] for r in during if r["bronze_freshness_s"] is not None]
    silver_f = [r["silver_freshness_s"] for r in during if r["silver_freshness_s"] is not None]
    replay_s = (replay_end - start).total_seconds()

    def rate(until: datetime | None) -> float | None:
        if until is None:
            return None
        seconds = (until - start).total_seconds()
        return log.total / seconds if seconds > 0 else None

    def times_real_time(until: datetime | None) -> float | None:
        if until is None:
            return None
        seconds = (until - start).total_seconds()
        return feed_s / seconds if seconds > 0 else None

    return {
        "scenario": name,
        "speed": speed,
        "messages": log.total,
        "feed_s": feed_s,
        "replay_s": replay_s,
        "offered_msgs_per_s": log.total / replay_s if replay_s > 0 else None,
        "bronze_freshness_p50_s": percentile(bronze_f, 50),
        "bronze_freshness_p95_s": percentile(bronze_f, 95),
        "silver_freshness_p50_s": percentile(silver_f, 50),
        "silver_freshness_p95_s": percentile(silver_f, 95),
        "silver_freshness_at_replay_end_s": silver_f[-1] if silver_f else None,
        "lag_max_messages": max((r["lag_messages"] for r in rows), default=None),
        "bronze_msgs_per_s": rate(bronze_caught_up),
        "silver_msgs_per_s": rate(silver_caught_up),
        "silver_x_real_time": times_real_time(silver_caught_up),
        "silver_drain_s": (silver_caught_up - replay_end).total_seconds()
        if silver_caught_up
        else None,
        "silver_caught_up": silver_caught_up is not None,
        "window_last_received": window_last_received,
    }

"""What the benchmark replays (task 13.1).

Two captured weekdays with no gaps: 9 Dec 2026 (832,824 messages; the busiest hours carry about
49,000, 13.7 a second) and 8 Dec (849,987). Each scenario replays its own window, so no message
is sent twice (silver would merge a repeat into the row it already has, and the counts would
mean less). Windows are sized so each paced replay takes 15 minutes.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta


@dataclass(frozen=True)
class Scenario:
    name: str
    start: datetime  # receive-time window of the captured feed, UTC
    end: datetime
    speed: float  # N x real time; 0 = as fast as possible (a backlog to drain)
    drain_timeout_s: float = 600  # after the replay, how long to wait for silver to catch up

    @property
    def feed_s(self) -> float:
        return (self.end - self.start).total_seconds()

    @property
    def replay_s(self) -> float | None:
        """How long the paced replay takes; None at full speed."""
        return self.feed_s / self.speed if self.speed else None


def _t(day: int, hour: int, minute: int = 0) -> datetime:
    return datetime(2026, 12, day, hour, minute, tzinfo=UTC)


PLAN = (
    Scenario("1x", _t(9, 8), _t(9, 8, 15), 1),
    Scenario("10x", _t(9, 8, 15), _t(9, 10, 45), 10),
    Scenario("50x", _t(9, 10, 45), _t(9, 23, 15), 50, drain_timeout_s=1200),
    Scenario("max", _t(8, 6), _t(8, 18), 0, drain_timeout_s=2400),
)

# A rehearsal of the whole procedure in about 10 minutes, on small windows of another day.
REHEARSAL = (
    Scenario("rehearsal-10x", _t(7, 9), _t(7, 9, 20), 10, drain_timeout_s=300),
    Scenario("rehearsal-max", _t(7, 10), _t(7, 10, 30), 0, drain_timeout_s=300),
)


def total_minutes(plan: tuple[Scenario, ...]) -> float:
    """Paced replay time only (drains and set-up come on top)."""
    return sum(s.replay_s or 0 for s in plan) / 60


def days_needed(plan: tuple[Scenario, ...]) -> list[str]:
    days = set()
    for s in plan:
        t = s.start
        while t < s.end:
            days.add(t.strftime("%Y-%m-%d"))
            t += timedelta(hours=1)
    return sorted(days)

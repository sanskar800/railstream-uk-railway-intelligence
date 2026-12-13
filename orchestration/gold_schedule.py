"""Which gold build a run does (ADR-020, option A of 2026-12-13).

Measured on the VM (2026-12-12, 23:07-23:18 UTC): a today-only build took 262 s (models 124 s,
tests 133 s); the 3-day build 384 s (models 132 s, tests 242 s). Model time hardly depends on
the window (reading today's many small silver files dominates); the tests do. And only 0.21 %
of reports (9,749 of 4.62 M in 7 days) arrive after the 2-hour cover of their date ends. So:

- **frequent** (every 15 min): the UK dates touched in the last 2 hours (today; also yesterday
  until 02:00), quick tests only;
- **full** (on the hour, every 3 hours UTC): the 3-day window and every test, including the
  reconciliations tagged `heavy`. Late reports for older dates reach gold within 3 hours (6 at
  night: there is no 03:00 build, maintenance runs then).
"""

from __future__ import annotations

from datetime import datetime

FULL_EVERY_H = 3
RECENT_HOURS = 2


def is_full(run_time: datetime) -> bool:
    return run_time.minute == 0 and run_time.hour % FULL_EVERY_H == 0


def dbt_build_args(run_time: datetime) -> str:
    """Extra `dbt build` arguments for a run triggered at `run_time` (UTC)."""
    if is_full(run_time):
        return ""
    return f"--vars '{{\"rebuild_recent_hours\": {RECENT_HOURS}}}' --exclude tag:heavy"

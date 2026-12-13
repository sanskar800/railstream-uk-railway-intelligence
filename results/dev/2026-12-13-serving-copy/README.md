# Serving copy of gold (ADR-020): API timings before and after

Script: `pages.py` (first request = cold cache, then the same request again), run on the VM against
`http://127.0.0.1:8090` (no tunnel). The past day is 2026-12-08.

| Request (cold) | Before: Iceberg, 2026-12-13 ~14:00, load 1.7 | After: serving copy, 15:05, load 6.0 (gold build running) |
|---|---|---|
| Pulse (past) | 1.81 s | 0.54 s |
| Hotspots (past) | 0.95 s | 0.05 s |
| Incidents (past) | 0.80 s | 0.02 s |
| Operators | 0.44 s | 0.03 s |
| Map hour (past) | 1.19 s | 0.02 s |
| Incident replay (past) | 1.79 s | 0.52 s |
| Station BHM | 2.15 s | 0.05 s |
| Rankings stations 14 d | 1.08 s | 1.26 s |
| Rankings delay (past) | 2.74 s | 3.53 s |
| Journeys search (past, silver) | 1.14 s | 0.84 s |
| Journey (past, silver) | 2.75 s | 3.95 s |
| Live-day pages (warmed) | 2-22 ms | 0-11 ms |

The "before" figures are from the session log of 2026-12-13 (raw output not kept). The "after" raw
output is `after-sorted-1505utc.txt`.

Publishes (Airflow task `publish_serving`, from the task log):
- full, unsorted, 14:51: 62.2 s, 72.9 MB (during a gold build)
- window (11-13 Dec), 14:54: 15.4 s, 72.4 MB
- full, date-ordered, 15:03: 17.4 s, 58.7 MB

Light build (14:45 run, try 2): 36 tests, 196 s.

Delay ranking, split on the VM: the SQL takes 0.12 s, and fetching its 80,942 rows into Python
takes 2.2 s (DECIMAL(38,0) sums arrive as `Decimal` objects). Casting to BIGINT: 1.22 s -> 0.77 s.

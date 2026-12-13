# ADR-020: The API reads a local serving copy of gold; most builds are light

- **Status:** Accepted
- **Date:** 2026-12-13

## Context

Every page felt slow (2026-12-12). Three causes, measured on the VM:

1. **The API read gold straight from Iceberg.** Gold is rebuilt every 15 minutes (ADR-018), so by evening each table has about 150 data files and 75 delete files until the nightly compaction (F47). An uncached request reads dozens of objects and applies the delete files. On a quiet VM (load 1.7), the first request for each page took 0.4–2.75 s: for example pulse 1.81 s, journey 2.75 s, the delay ranking 2.74 s, station BHM 2.15 s. Repeats came from the cache in 4–13 ms.
2. **Builds took the CPU.** A full gold build (the 3-day window plus every test) took 384 s, at about 90 % CPU and load 12–15 on 2 OCPUs. Every request that missed the cache during a build waited for it.
3. **Most of that build was not needed every 15 minutes.** A today-only build took 262 s (models 124 s, tests 133 s); the 3-day build took 384 s (models 132 s, tests 242 s). Four reconciliation tests took 101 s of the today-only test time. Only 0.21 % of reports (9,749 of 4.62 M in 7 days) arrive after the 2-hour cover of their date ends.

The database is not in the wrong place: storage, catalog and API are on the same VM. The way the API reads gold was the problem.

## Decision

1. **A serving copy.** After each build, task `publish_serving` (`orchestration/serving.py`) writes gold into one local DuckDB file in volume `gold-serving`.
   - It copies the previous file and refreshes only the dated rows that a build can change. That is the 3-day window, starting earlier if the last publish was on an earlier day. The `locations` table is copied whole.
   - It checks the row count of every refreshed date against Iceberg, then saves a **new versioned file** (`gold-<UTC time>.duckdb`) and renames a `CURRENT` pointer to it.
   - DuckDB cannot attach one path twice, so files are never overwritten. The newest 3 are kept.
   - If the refresh fails (for example a new column after a `--full-refresh`), it copies everything; `--full` forces that. A failed publish leaves `CURRENT` as it was.
2. **The API reads views, not tables.** The SQL names `gold.<table>`, which are views in the API's own in-memory catalog (`serve/lake.py`, `link_gold`).
   - Every 10 s the API checks `CURRENT`. When it changes, the API attaches the new file read-only and repoints the views in one transaction.
   - Then it drops the cached answers that came from gold and wakes the cache warmer. The old file is detached 120 s later, so queries still running on it can finish.
   - Without a serving file, the views point at Iceberg (`lake.gold`), as before.
   - Iceberg stays the source of truth. The Data Explorer still reads Iceberg directly, because it is for exploring the lakehouse itself.
3. **Light builds between full ones** (`orchestration/gold_schedule.py`).
   - Every 3 hours on the hour, UTC, the build is full: the 3-day window and every test. At night that is 00:00 and then 06:00, because there are no builds from 03:00 to 03:59.
   - The other builds rebuild only the dates touched in the last 2 hours (`--vars rebuild_recent_hours`). They skip the four reconciliation tests tagged `heavy` (`--exclude tag:heavy`).

## Alternatives considered

- **Compact gold after every build.** This would rewrite every gold file four times an hour on 2 CPUs. It also leaves the API reading object storage through the catalog.
- **Postgres as the serving database.** Postgres already runs, but it would need loading code, a schema to keep in step with dbt, and indexes. DuckDB reads the same SQL the API already has. One file is easy to replace atomically.
- **Longer cache TTLs only.** This hides the cost for warm pages, not the first visit or anything off the warm list.
- **Building less often (hourly).** Live pages would be up to an hour old, and they are the product's point.

## Consequences

- API queries for gold read one compact local file. The before-and-after numbers are in findings F48, measured on the VM.
- Gold reaches the API up to about 10 s after a publish, plus the publish time.
- Late reports for dates older than 2 hours reach gold at the next full build: within 3 hours, or 6 overnight. The rows are the same once that build runs.
- The heavy reconciliation tests run 7 times a day, not 92. A break is found within 3 hours, not 15 minutes.
- The volume holds 3 copies of gold. Disk is watched by the status page and the OCI alarm.
- Order of deployment: `make airflow` first (it creates the volume and the DAG imports the new module), then `make serve`.
- This decision is wrong if the publish takes most of a build slot, or if the copy differs from Iceberg. The publish checks the row counts of every refreshed date and fails the task if they differ.

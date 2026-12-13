"""The serving copy of gold (ADR-020): one local DuckDB file the API reads instead of Iceberg.

Iceberg stays the source of truth. But gold is rebuilt every 15 minutes, and by evening each table
is ~150 data files and ~75 delete files until the nightly compaction (findings F47), so every
uncached API query read dozens of objects and applied delete files, while competing for 2 CPUs
with Spark and dbt. Gold itself is small (~50 MB compacted), so after each build it is copied
into one compact local file:

1. Copy the current file (or start empty), refresh the last 3 UK dates of each dated table from
   Iceberg (the window every build may have changed, ADR-018), and replace the small tables whole.
   If the last publish was on an earlier day, its window start is used: nothing is skipped.
2. Check that each refreshed date has the same row count as Iceberg.
3. Save it as a new versioned file, then point `CURRENT` at it (a rename: atomic). The API
   attaches the new file next to the old one and switches over; DuckDB cannot attach one path
   twice, so files are never overwritten. The last KEEP files are kept.

If the incremental refresh fails (a new column after a --full-refresh, a missing table), the file
is rebuilt whole from Iceberg. `--full` forces that (after `make gold-backfill`).

    /opt/dbt/bin/python -m orchestration.serving [--full]     (in the Airflow container)
"""

from __future__ import annotations

import argparse
import os
import shutil
import time
from collections.abc import Callable
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb

DATED = ("punctuality_hourly", "delay_hotspots", "reactionary_delay", "incident_events")
WHOLE = ("locations",)
WINDOW_DAYS = 3  # the rolling rebuild window of every full gold build (ADR-018)
KEEP = 3
POINTER = "CURRENT"


def window_start(now: datetime, days: int = WINDOW_DAYS) -> date:
    return now.astimezone(ZoneInfo("Europe/London")).date() - timedelta(days=days - 1)


def attach_lake(con: duckdb.DuckDBPyConnection, env: dict | None = None) -> None:
    """Iceberg gold, read-only, with dbt's storage key (the Airflow container's own)."""
    env = env if env is not None else dict(os.environ)

    def lit(text: str) -> str:
        return "'" + text.replace("'", "''") + "'"

    con.execute("LOAD iceberg; LOAD httpfs; LOAD icu; SET TimeZone = 'UTC'")
    con.execute("SET threads = 2; SET memory_limit = '1000MB'")  # as dbt (transform/profiles.yml)
    con.execute(
        f"CREATE SECRET lake_key (TYPE s3, KEY_ID {lit(env['DBT_S3_ACCESS_KEY'])}, "
        f"SECRET {lit(env['DBT_S3_SECRET_KEY'])}, ENDPOINT 'seaweedfs:8333', "
        "URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')"
    )
    uri = env.get("CATALOG_URI", "http://lakekeeper:8181/catalog").replace("'", "")
    con.execute(
        f"ATTACH 'railstream' AS lake (TYPE iceberg, ENDPOINT '{uri}', "
        "AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', READ_ONLY)"
    )


def _counts(con, schema: str, table: str, start: date) -> dict:
    """Rows per date from `start`; schema "gold" is this file, "lake.gold" is Iceberg."""
    rows = con.execute(
        f"SELECT local_date, count(*) FROM {schema}.{table} WHERE local_date >= ? GROUP BY 1",
        [start],
    ).fetchall()
    return {d: n for d, n in rows}


def _fill(con, start: date | None) -> None:
    """Refresh dated tables from `start` (None: whole), replace the small ones whole. Rows are
    written in date order, so a query for one day skips the other row groups (F48: 2x faster
    for a past day, and 58 MB instead of 73)."""
    con.execute("CREATE SCHEMA IF NOT EXISTS gold")
    for table in DATED:
        if start is None:
            con.execute(
                f"CREATE OR REPLACE TABLE gold.{table} AS "
                f"SELECT * FROM lake.gold.{table} ORDER BY local_date"
            )
        else:
            con.execute(f"DELETE FROM gold.{table} WHERE local_date >= ?", [start])
            con.execute(
                f"INSERT INTO gold.{table} SELECT * FROM lake.gold.{table} "
                "WHERE local_date >= ? ORDER BY local_date",
                [start],
            )
    for table in WHOLE:
        con.execute(f"CREATE OR REPLACE TABLE gold.{table} AS SELECT * FROM lake.gold.{table}")


def _verify(con, start: date) -> None:
    for table in DATED:
        here, there = _counts(con, "gold", table, start), _counts(con, "lake.gold", table, start)
        if here != there:
            raise RuntimeError(f"serving copy differs from Iceberg: gold.{table} {here} vs {there}")
    for table in WHOLE:
        here = con.execute(f"SELECT count(*) FROM gold.{table}").fetchone()[0]
        there = con.execute(f"SELECT count(*) FROM lake.gold.{table}").fetchone()[0]
        if here != there:
            raise RuntimeError(f"serving copy differs from Iceberg: gold.{table} {here} vs {there}")


def current_file(directory: Path, pointer: str = POINTER) -> Path | None:
    """The file a pointer (`CURRENT`, `JOURNEYS`) names, if it exists."""
    try:
        name = (directory / pointer).read_text().strip()
    except OSError:
        return None
    path = directory / name
    return path if name and path.is_file() else None


def _previous_start(path: Path) -> date | None:
    try:
        with duckdb.connect(str(path), read_only=True) as con:
            return con.execute("SELECT window_start FROM published").fetchone()[0]
    except duckdb.Error:
        return None


def _prune(directory: Path, keep: Path, prefix: str = "gold", versions: int = KEEP) -> None:
    files = sorted(directory.glob(f"{prefix}-*.duckdb"))
    for old in files[:-versions]:
        if old != keep:
            old.unlink(missing_ok=True)
            Path(f"{old}.wal").unlink(missing_ok=True)


def _install(new: Path, final: Path, pointer: str) -> None:
    """Give the finished file its name, then point `pointer` at it (a rename: atomic)."""
    os.chmod(new, 0o644)  # the API reads it as another user
    os.replace(new, final)
    tmp = final.parent / f"{pointer}.tmp"
    tmp.write_text(final.name + "\n")
    os.chmod(tmp, 0o644)
    os.replace(tmp, final.parent / pointer)  # the API sees the old name or the new


def publish(
    directory: Path,
    attach: Callable[[duckdb.DuckDBPyConnection], None] = attach_lake,
    now: datetime | None = None,
    full: bool = False,
) -> dict:
    """Write a new serving file and point CURRENT at it; returns what was done (for the log)."""
    started = time.monotonic()
    now = now or datetime.now(ZoneInfo("UTC"))
    start = window_start(now)
    directory.mkdir(parents=True, exist_ok=True)
    stamp = now.astimezone(ZoneInfo("UTC")).strftime("%Y%m%dT%H%M%S")
    final = directory / f"gold-{stamp}.duckdb"
    new = directory / f"gold-{stamp}.tmp"
    for leftover in (new, Path(f"{new}.wal")):
        leftover.unlink(missing_ok=True)

    current = current_file(directory)
    previous = _previous_start(current) if current and not full else None
    refresh_from = min(previous, start) if previous else None
    mode = "window" if refresh_from else "full"
    if mode == "window":
        shutil.copyfile(current, new)
    try:
        con = duckdb.connect(str(new))
        try:
            attach(con)
            with con.cursor() as cur:
                cur.execute("BEGIN")
                _fill(cur, refresh_from)
                cur.execute("COMMIT")
        except duckdb.Error:
            if mode == "full":
                raise
            con.close()  # e.g. a changed column list: rebuild the file whole
            new.unlink(missing_ok=True)
            con = duckdb.connect(str(new))
            attach(con)
            mode, refresh_from = "full (fallback)", None
            _fill(con, None)
        _verify(con, refresh_from or start)
        con.execute(
            "CREATE OR REPLACE TABLE published AS SELECT ?::TIMESTAMPTZ AS published_at, "
            "? AS mode, ?::DATE AS window_start",
            [now, mode, start],
        )
        rows = {
            t: con.execute(f"SELECT count(*) FROM gold.{t}").fetchone()[0] for t in DATED + WHOLE
        }
        con.execute("CHECKPOINT")  # everything in the file: no WAL travels with it
        con.close()
        _install(new, final, POINTER)
    except BaseException:
        new.unlink(missing_ok=True)
        raise
    _prune(directory, final)
    return {
        "mode": mode,
        "refreshed_from": refresh_from.isoformat() if refresh_from else "all",
        "file": final.name,
        "rows": rows,
        "bytes": final.stat().st_size,
        "seconds": round(time.monotonic() - started, 1),
    }


JOURNEY_POINTER = "JOURNEYS"
JOURNEY_DAYS = 14
# What the journey pages read (serve/journey.py): the scope filters and the report order.
JOURNEY_COLUMNS = (
    "train_id", "toc_id", "event_type", "planned_event_type", "actual_ts", "planned_ts",
    "gbtt_ts", "loc_stanox", "location_name", "crs", "platform", "delay_min",
    "variation_status", "identity_unresolved", "msg_queue_ts", "event_key",
)  # fmt: skip


SILVER_LAG = timedelta(minutes=15)  # silver ran 69 s behind the feed (F47); keep a wide margin


def journey_range(now: datetime, days: int = JOURNEY_DAYS) -> tuple[datetime, datetime]:
    """UTC bounds of the copy: from the start of the UK day `days + 1` ago up to 15 minutes
    before now. A day's trains report until noon the next day (serve/journey.py, day_window),
    and the API reads a day from the copy only if its whole window is inside: after the nightly
    build that is up to the day before yesterday, after the 12:45 UTC build up to yesterday."""
    london = ZoneInfo("Europe/London")
    today = now.astimezone(london).date()
    first = datetime.combine(today - timedelta(days=days + 1), datetime.min.time(), london)
    end = (now - SILVER_LAG).astimezone(ZoneInfo("UTC")).replace(second=0, microsecond=0)
    return first.astimezone(ZoneInfo("UTC")), end


def publish_journeys(
    directory: Path,
    attach: Callable[[duckdb.DuckDBPyConnection], None] = attach_lake,
    now: datetime | None = None,
) -> dict:
    """Copy recent silver for the journey pages (ADR-020 addendum): the last 14 complete days,
    with a `headcode` column, sorted by headcode and train, so finding one train or headcode
    skips almost every row group. Rebuilt whole each night after silver's compaction."""
    started = time.monotonic()
    now = now or datetime.now(ZoneInfo("UTC"))
    start, end = journey_range(now)
    directory.mkdir(parents=True, exist_ok=True)
    stamp = now.astimezone(ZoneInfo("UTC")).strftime("%Y%m%dT%H%M%S")
    final = directory / f"journeys-{stamp}.duckdb"
    new = directory / f"journeys-{stamp}.tmp"
    for leftover in (new, Path(f"{new}.wal")):
        leftover.unlink(missing_ok=True)
    columns = ", ".join(JOURNEY_COLUMNS)
    where = "actual_ts >= ? AND actual_ts < ?"
    try:
        con = duckdb.connect(str(new))
        attach(con)
        con.execute("CREATE SCHEMA silver")
        # One transaction: DuckDB reads one Iceberg snapshot for all of it, so the check below
        # compares like with like while silver keeps committing (a late report once made the
        # counts differ by 1 outside a transaction, F50).
        con.execute("BEGIN")
        con.execute(
            f"CREATE TABLE silver.trust_movement AS SELECT {columns}, "
            f"substr(train_id, 3, 4) AS headcode FROM lake.silver.trust_movement WHERE {where} "
            "ORDER BY headcode, train_id, actual_ts",
            [start, end],
        )
        here = con.execute("SELECT count(*) FROM silver.trust_movement").fetchone()[0]
        there = con.execute(
            f"SELECT count(*) FROM lake.silver.trust_movement WHERE {where}", [start, end]
        ).fetchone()[0]
        if here != there:
            raise RuntimeError(f"journey copy has {here} rows, silver {there}")
        con.execute("COMMIT")
        con.execute(
            "CREATE TABLE published AS SELECT ?::TIMESTAMPTZ AS published_at, "
            "?::TIMESTAMPTZ AS covered_from, ?::TIMESTAMPTZ AS covered_to",
            [now, start, end],
        )
        con.execute("CHECKPOINT")
        con.close()
        _install(new, final, JOURNEY_POINTER)
    except BaseException:
        new.unlink(missing_ok=True)
        raise
    _prune(directory, final, prefix="journeys", versions=2)
    return {
        "file": final.name,
        "covered": [start.isoformat(), end.isoformat()],
        "rows": here,
        "bytes": final.stat().st_size,
        "seconds": round(time.monotonic() - started, 1),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--full", action="store_true", help="rebuild the whole file")
    parser.add_argument("--journeys", action="store_true", help="the recent-silver copy instead")
    args = parser.parse_args()
    directory = Path(os.environ.get("SERVING_DIR", "/opt/serving"))
    if args.journeys:
        print(f"SERVING journeys published {publish_journeys(directory)}", flush=True)
        return
    result = publish(directory, full=args.full)
    print(f"SERVING published {result}", flush=True)


if __name__ == "__main__":
    main()

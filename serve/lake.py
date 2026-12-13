"""Read-only access to the lakehouse for the API: DuckDB, the REST catalog and the `viewer` key.

One DuckDB database per process: the catalog is attached once, and each request gets its own
cursor (DuckDB connections are not shared between threads; cursors are). The storage key can
only read and list the warehouse bucket (infra/compose/init/seaweedfs-start.sh), so nothing the
API runs, by bug or by request, can change data. Memory is capped: the API shares a 2-OCPU VM
with the live pipeline.
"""

from __future__ import annotations

import contextlib
import os
import threading
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import duckdb


def quote(text: str) -> str:
    """A SQL string literal."""
    return "'" + text.replace("'", "''") + "'"


def plain(value):
    """JSON-friendly scalars: dates as ISO strings, decimals (Iceberg sums) as numbers."""
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value


def catalog_uri(env: dict) -> str:
    return env.get("CATALOG_URI", "http://lakekeeper:8181/catalog").replace("'", "")


def open_lake(env: dict, memory_limit: str, threads: int) -> duckdb.DuckDBPyConnection:
    """A DuckDB database with the Iceberg catalog attached as `lake`, read-only."""
    config = {"memory_limit": memory_limit}
    if env.get("API_DUCKDB_EXTENSIONS"):  # installed into the image at build time
        config["extension_directory"] = env["API_DUCKDB_EXTENSIONS"]
    db = duckdb.connect(config=config)
    db.execute(
        f"LOAD iceberg; LOAD httpfs; LOAD icu; SET threads = {int(threads)}; "
        "SET GLOBAL TimeZone = 'UTC'"
    )
    # CREATE SECRET takes no query parameters: literals, with quotes escaped.
    key, secret = quote(env["VIEWER_S3_ACCESS_KEY"]), quote(env["VIEWER_S3_SECRET_KEY"])
    s3 = quote(env.get("S3_ENDPOINT", "seaweedfs:8333"))
    db.execute(
        f"CREATE SECRET viewer (TYPE s3, KEY_ID {key}, SECRET {secret}, ENDPOINT {s3}, "
        "URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')"
    )
    db.execute(
        f"ATTACH 'railstream' AS lake (TYPE iceberg, ENDPOINT '{catalog_uri(env)}', "
        "AUTHORIZATION_TYPE 'none', ACCESS_DELEGATION_MODE 'none', READ_ONLY)"
    )
    return db


GOLD_TABLES = (
    "punctuality_hourly",
    "delay_hotspots",
    "reactionary_delay",
    "incident_events",
    "locations",
)
DETACH_AFTER_S = 120  # an old serving file stays attached this long for queries still using it


def link_gold(db: duckdb.DuckDBPyConnection, source: str) -> None:
    """Point the views `gold.<table>` at `source` (`lake.gold` = Iceberg, or `serving_N.gold`
    = a serving file), in one transaction: a query sees the old source or the new one."""
    catalog, schema = source.split(".")
    kind = db.execute(
        "SELECT type FROM duckdb_databases() WHERE database_name = ?", [catalog]
    ).fetchone()
    if kind and kind[0] == "iceberg":  # Iceberg tables are only listed on demand: link all
        present = set(GOLD_TABLES)
    else:
        present = {
            r[0]
            for r in db.execute(
                "SELECT table_name FROM duckdb_tables() "
                "WHERE database_name = ? AND schema_name = ?",
                [catalog, schema],
            ).fetchall()
        }
    db.execute("CREATE SCHEMA IF NOT EXISTS memory.gold")
    db.execute("BEGIN")
    try:
        for table in GOLD_TABLES:
            if table in present:
                db.execute(
                    f"CREATE OR REPLACE VIEW memory.gold.{table} AS SELECT * FROM {source}.{table}"
                )
        db.execute("COMMIT")
    except duckdb.Error:
        db.execute("ROLLBACK")
        raise


def serving_file(directory: str | None, pointer: str = "CURRENT") -> str | None:
    """The serving copy a pointer names (orchestration/serving.py), if it exists: `CURRENT`
    for gold, `JOURNEYS` for recent silver."""
    if not directory:
        return None
    try:
        name = (Path(directory) / pointer).read_text().strip()
    except OSError:
        return None
    path = Path(directory) / name
    return str(path) if name and path.is_file() else None


# The journey pages read silver through these views (serve/journey.py), both with a `headcode`
# column: `recent` is the nightly copy of the last 14 complete days, sorted by headcode and train
# (ADR-020); `live` is Iceberg, for the days the copy does not cover.
RECENT_SILVER = "memory.journeys.recent"
LIVE_SILVER = "memory.journeys.live"


def link_silver(db: duckdb.DuckDBPyConnection, source: str = "lake.silver") -> None:
    """Create the `live` journey view over `source`.trust_movement (Iceberg in production)."""
    db.execute("CREATE SCHEMA IF NOT EXISTS memory.journeys")
    db.execute(
        f"CREATE OR REPLACE VIEW {LIVE_SILVER} AS "
        f"SELECT *, substr(train_id, 3, 4) AS headcode FROM {source}.trust_movement"
    )


class Lake:
    journeys_cover: tuple[datetime, datetime] | None = None  # UTC [from, to) of the journey copy

    def __init__(
        self, env: dict | None = None, db: duckdb.DuckDBPyConnection | None = None
    ) -> None:
        """`db` (with a `lake` database attached) is injected in tests."""
        env = env if env is not None else dict(os.environ)
        self.db = db or open_lake(env, env.get("API_DUCKDB_MEMORY", "512MB"), threads=2)
        self.serving_dir = env.get("API_SERVING_DIR")
        self.gold_source: str | None = None  # the serving file in use; None = Iceberg
        self.journeys_source: str | None = None
        self._aliases: dict[str, str | None] = {"serving": None, "journeys": None}
        self._generation = 0
        self._swap = threading.Lock()
        link_gold(self.db, "lake.gold")
        with contextlib.suppress(duckdb.CatalogException):  # a lake without silver (tests)
            link_silver(self.db)
        self.refresh_gold()
        self.refresh_journeys()

    def _attach(self, path: str, prefix: str) -> str:
        self._generation += 1
        alias = f"{prefix}_{self._generation}"
        self.db.execute(f"ATTACH {quote(path)} AS {alias} (READ_ONLY)")
        return alias

    def _replace(self, prefix: str, alias: str | None) -> None:
        old, self._aliases[prefix] = self._aliases[prefix], alias
        if old:  # queries already running on the old file finish first
            self._detach_later(old)

    def refresh_gold(self) -> bool:
        """Read gold from the newest serving file (ADR-020), or from Iceberg when there is none.
        True if the source changed. The old file stays attached for queries still running."""
        path = serving_file(self.serving_dir)
        with self._swap:
            if path == self.gold_source:
                return False
            alias = None
            if path is None:
                link_gold(self.db, "lake.gold")
            else:
                alias = self._attach(path, "serving")
                try:
                    link_gold(self.db, f"{alias}.gold")
                except duckdb.Error:
                    self.db.execute(f"DETACH {alias}")
                    raise
            self.gold_source = path
            self._replace("serving", alias)
        return True

    def refresh_journeys(self) -> bool:
        """Use the newest journey copy for the days it covers; True if it changed."""
        path = serving_file(self.serving_dir, "JOURNEYS")
        with self._swap:
            if path == self.journeys_source:
                return False
            alias, cover = None, None
            if path is not None:
                alias = self._attach(path, "journeys")
                try:
                    self.db.execute("CREATE SCHEMA IF NOT EXISTS memory.journeys")
                    self.db.execute(
                        f"CREATE OR REPLACE VIEW {RECENT_SILVER} AS "
                        f"SELECT * FROM {alias}.silver.trust_movement"
                    )
                    cover = self.db.execute(
                        f"SELECT covered_from, covered_to FROM {alias}.published"
                    ).fetchone()
                except duckdb.Error:
                    self.db.execute(f"DETACH {alias}")
                    raise
            self.journeys_source, self.journeys_cover = path, cover
            self._replace("journeys", alias)
        return True

    def silver_for(self, start: datetime, end: datetime) -> str:
        """The journey view for reports in [start, end): the copy if it holds all of them."""
        cover = self.journeys_cover
        if cover and cover[0] <= start and end <= cover[1]:
            return RECENT_SILVER
        return LIVE_SILVER

    def _detach_later(self, alias: str, tries: int = 3) -> None:
        timer = threading.Timer(DETACH_AFTER_S, self._detach, [alias, tries])
        timer.daemon = True
        timer.start()

    def _detach(self, alias: str, tries: int) -> None:
        """Close an old serving file; a deleted file's disk space is freed only then."""
        try:
            self.db.execute(f"DETACH DATABASE IF EXISTS {alias}")
        except duckdb.Error:  # still in use: try again later
            if tries > 1:
                self._detach_later(alias, tries - 1)

    def query(self, sql: str, params: list | None = None) -> list[dict]:
        cursor = self.db.cursor()
        try:
            result = cursor.execute(sql, params or [])
            columns = [d[0] for d in result.description]
            return [dict(zip(columns, map(plain, row), strict=True)) for row in result.fetchall()]
        finally:
            cursor.close()

"""Read-only access to the lakehouse for the API: DuckDB, the REST catalog and the `viewer` key.

One DuckDB database per process: the catalog is attached once, and each request gets its own
cursor (DuckDB connections are not shared between threads; cursors are). The storage key can
only read and list the warehouse bucket (infra/compose/init/seaweedfs-start.sh), so nothing the
API runs, by bug or by request, can change data. Memory is capped: the API shares a 2-OCPU VM
with the live pipeline.
"""

from __future__ import annotations

import os
from datetime import date, datetime
from decimal import Decimal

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


class Lake:
    def __init__(self, env: dict | None = None) -> None:
        env = env if env is not None else dict(os.environ)
        self.db = open_lake(env, env.get("API_DUCKDB_MEMORY", "512MB"), threads=2)

    def query(self, sql: str, params: list | None = None) -> list[dict]:
        cursor = self.db.cursor()
        try:
            result = cursor.execute(sql, params or [])
            columns = [d[0] for d in result.description]
            return [dict(zip(columns, map(plain, row), strict=True)) for row in result.fetchall()]
        finally:
            cursor.close()

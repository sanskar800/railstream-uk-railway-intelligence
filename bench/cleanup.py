"""Remove the benchmark's tables and checkpoints (run in the Spark image; bench/run.py calls it
before and after every run). Topics are removed by bench/run.py itself."""

from __future__ import annotations

import shutil
from pathlib import Path

NAMESPACES = ("bench_bronze", "bench_silver")
CHECKPOINTS = (
    "/checkpoints/bench_bronze_trust_movement",
    "/checkpoints/bench_silver_trust_movement",
)


def main() -> None:
    from streaming.session import build_session

    spark = build_session("bench_cleanup")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for namespace in NAMESPACES:
            if not spark.catalog.databaseExists(namespace):
                continue
            for row in spark.sql(f"SHOW TABLES IN {namespace}").collect():
                spark.sql(f"DROP TABLE IF EXISTS {namespace}.{row.tableName}")  # Lakekeeper deletes
            spark.sql(f"DROP NAMESPACE IF EXISTS {namespace}")
        for checkpoint in CHECKPOINTS:
            shutil.rmtree(checkpoint, ignore_errors=True)
        left = [n for n in NAMESPACES if spark.catalog.databaseExists(n)]
        left += [c for c in CHECKPOINTS if Path(c).exists()]
        print(f"BENCH_CLEANUP left={left}", flush=True)
        if left:
            raise SystemExit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

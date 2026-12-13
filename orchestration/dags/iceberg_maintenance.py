"""Nightly Iceberg maintenance: compact, expire snapshots, remove orphans, record before/after.

One task per table, in sequence (the streaming jobs keep committing meanwhile, so tables are done
one at a time). Spark work runs on the Spark Connect server (ADR-015); rules in
orchestration/maintenance.py. Results accumulate in ops.maintenance_runs. After silver, the
journey pages' local copy of recent silver is rebuilt (orchestration/serving.py, ADR-020).
"""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

# Gold first: small (1-4 min each), and it must be compacted inside the hour when no gold
# build runs. Last, when a long bronze run overran, gold was skipped and stayed broken for
# days (findings F38).
TABLES = [
    "gold.punctuality_hourly",
    "gold.delay_hotspots",
    "gold.reactionary_delay",
    "gold.incident_events",
    "gold.locations",
    "bronze.trust_movement",
    "silver.movement_revisions",
    "silver.trust_movement",
    "silver.rejected_messages",
    "ref.locations",
]


@dag(
    dag_id="iceberg_maintenance",
    schedule="0 3 * * *",  # 03:00 UTC: quiet hours, before the Mon/Thu 04:00 CORPUS refresh
    start_date=datetime(2026, 11, 17, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    # Measured 27 Nov-10 Dec: bronze 13.5-19 min, silver 4-14 min, gold 1-4 min per table;
    # one hour cut runs short and a skipped night made the next one longer (F38).
    dagrun_timeout=timedelta(hours=2),
    tags=["railstream", "maintenance"],
)
def iceberg_maintenance():
    previous = None
    for table in TABLES:

        @task(
            task_id=f"maintain_{table.replace('.', '_')}", execution_timeout=timedelta(minutes=45)
        )
        def maintain(table_name: str = table):
            from orchestration.maintenance import connect, maintain_table, policy_for, record_run

            spark = connect()
            record = maintain_table(spark, policy_for(table_name))
            record_run(spark, record)
            print(
                f"MAINTENANCE {table_name}: files {record['data_files_before']} -> "
                f"{record['data_files_after']}, snapshots {record['snapshots_before']} -> "
                f"{record['snapshots_after']}, {record['duration_s']}s"
            )
            return {k: v for k, v in record.items() if k != "started_at"}

        current = maintain()
        if previous is not None:
            previous >> current
        previous = current
        if table == "silver.trust_movement":
            silver = current

    # The journey pages' copy of the last 14 complete days of silver (ADR-020), right after
    # silver's compaction, when reading it is quickest. Runs even if that compaction failed:
    # silver is still correct, only slower to read. A failed copy leaves yesterday's in use.
    journeys = BashOperator(
        task_id="publish_journeys",
        bash_command=(
            "cd /opt/railstream && /opt/dbt/bin/python -m orchestration.serving --journeys"
        ),
        trigger_rule="all_done",
        do_xcom_push=False,
        execution_timeout=timedelta(minutes=20),
    )
    silver >> journeys


iceberg_maintenance()

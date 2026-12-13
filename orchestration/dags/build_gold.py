"""Rebuild the gold layer every 15 minutes: check silver's freshness, dbt build, then publish the
serving copy the API reads (ADR-020). dbt runs in the image's own environment, inside this
container (ADR-017).

Every 3 hours on the hour the build is full: the rolling 3-day window (ADR-018) and every test.
In between it rebuilds only the dates touched in the last 2 hours, without the heavy
reconciliation tests (orchestration/gold_schedule.py has the measurements)."""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

from orchestration.gold_schedule import dbt_build_args

DBT = "mkdir -p /opt/airflow/dbt && /opt/dbt/bin/dbt"


@dag(
    dag_id="build_gold",
    # Not during 03:00-03:59 UTC: nightly maintenance compacts gold then, and a concurrent
    # commit would make one of them fail and retry (ADR-018).
    schedule="*/15 0-2,4-23 * * *",
    start_date=datetime(2026, 11, 23, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,  # never two builds writing gold at once
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    dagrun_timeout=timedelta(minutes=14),  # finish before the next slot
    tags=["railstream", "gold"],
    user_defined_macros={"dbt_build_args": dbt_build_args},
)
def build_gold():
    # Fails (error_after: 2 h) if silver has stalled, so gold is never rebuilt on stale data
    # without anyone noticing; warns after 30 min (transform/models/staging/sources.yml).
    # do_xcom_push=False: nothing reads the output, and storing it is one more API call that can
    # time out when the VM is busy (a successful build was once marked failed that way, F31).
    freshness = BashOperator(
        task_id="silver_freshness", bash_command=f"{DBT} source freshness", do_xcom_push=False
    )
    build = BashOperator(
        task_id="dbt_build",
        # The run's own trigger time decides: full or frequent (same answer on a retry).
        bash_command=f"{DBT} build {{{{ dbt_build_args(data_interval_end) }}}}",
        do_xcom_push=False,
        execution_timeout=timedelta(minutes=12),
    )
    # A local DuckDB copy of gold for the API (ADR-020); a failed publish leaves the previous
    # copy in place, so the API keeps serving the last good gold.
    publish = BashOperator(
        task_id="publish_serving",
        bash_command="cd /opt/railstream && /opt/dbt/bin/python -m orchestration.serving",
        do_xcom_push=False,
        execution_timeout=timedelta(minutes=5),
    )
    freshness >> build >> publish


build_gold()

"""Rebuild the gold layer every 15 minutes: check silver's freshness, then dbt build (all models,
all tests) over the rolling window of the last 3 UK dates (ADR-018). dbt runs in the
image's own environment, inside this container (ADR-017)."""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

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
        bash_command=f"{DBT} build",
        do_xcom_push=False,
        execution_timeout=timedelta(minutes=12),
    )
    freshness >> build


build_gold()

"""Midday rebuild of the journey pages' copy of recent silver (ADR-020).

The nightly maintenance run rebuilds it after silver's compaction. A day's trains report until
noon the next day, so only a copy made after noon UK time can serve yesterday: without this
run, yesterday's journeys would read Iceberg (6 s at busy times, F50) until the next night.
"""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag


@dag(
    dag_id="journeys_copy",
    schedule="45 12 * * *",  # after noon in London in winter (12:00 UTC) and summer (11:00 UTC)
    start_date=datetime(2026, 12, 13, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    dagrun_timeout=timedelta(minutes=30),
    tags=["railstream", "serving"],
)
def journeys_copy():
    BashOperator(
        task_id="publish_journeys",
        bash_command=(
            "cd /opt/railstream && /opt/dbt/bin/python -m orchestration.serving --journeys"
        ),
        do_xcom_push=False,
        execution_timeout=timedelta(minutes=20),
    )


journeys_copy()

"""
Daily credit risk pipeline.

extract -> transform -> score -> load -> cleanup

Task boundaries match the module boundaries in src/jobs/, so a failure
points at exactly one stage rather than one long script.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.tasks import (
    task_extract, task_transform, task_score, task_load, task_cleanup,
)

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="creditflow_daily",
    description="Daily credit risk scoring: Postgres + MongoDB -> analytics mart",
    default_args=default_args,
    start_date=datetime(2026, 8, 1),
    schedule="0 2 * * *",          # 02:00 daily
    catchup=False,                  # don't backfill every day since start_date
    max_active_runs=1,              # one run at a time - they share the mart
    tags=["creditflow", "credit-risk"],
) as dag:

    # {{ ds }} is Airflow's logical date for the run (YYYY-MM-DD).
    # Using it rather than date.today() is what makes backfills correct:
    # re-running last Tuesday writes to Tuesday's partition, not today's.
    SCORE_DATE = "{{ ds }}"

    extract = PythonOperator(
        task_id="extract",
        python_callable=task_extract,
        op_kwargs={"score_date": SCORE_DATE},
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=task_transform,
        op_kwargs={"score_date": SCORE_DATE},
    )

    score = PythonOperator(
        task_id="score",
        python_callable=task_score,
        op_kwargs={"score_date": SCORE_DATE},
    )

    load = PythonOperator(
        task_id="load",
        python_callable=task_load,
        op_kwargs={"score_date": SCORE_DATE},
    )

    cleanup = PythonOperator(
        task_id="cleanup",
        python_callable=task_cleanup,
        op_kwargs={"score_date": SCORE_DATE},
        trigger_rule="all_success",
    )

    extract >> transform >> score >> load >> cleanup
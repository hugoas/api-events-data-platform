"""Orchestrate the existing Medallion CLIs in the isolated pipeline interpreter."""

from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator


PYTHON = '"${PYSPARK_PYTHON:?Configure the pipeline interpreter}"'

with DAG(
    dag_id="api_events_pipeline",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    dagrun_timeout=timedelta(minutes=45),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=15),
    },
    tags=["data-engineering", "medallion", "pyspark", "delta-lake"],
) as dag:
    validate_source = BashOperator(
        task_id="validate_source",
        bash_command=f"{PYTHON} -m src.data_quality source",
        do_xcom_push=False,
        skip_on_exit_code=None,
    )
    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=f"{PYTHON} -m src.bronze",
        do_xcom_push=False,
        skip_on_exit_code=None,
    )
    transform_requests = BashOperator(
        task_id="transform_requests",
        bash_command=f"{PYTHON} -m src.silver api_request",
        do_xcom_push=False,
        skip_on_exit_code=None,
    )
    transform_responses = BashOperator(
        task_id="transform_responses",
        bash_command=f"{PYTHON} -m src.silver api_response",
        do_xcom_push=False,
        skip_on_exit_code=None,
    )
    validate_silver = BashOperator(
        task_id="validate_silver",
        bash_command=f"{PYTHON} -m src.data_quality silver",
        do_xcom_push=False,
        skip_on_exit_code=None,
    )
    build_gold = BashOperator(
        task_id="build_gold",
        bash_command=(
            f"set -o pipefail; {PYTHON} -m src.gold 2>&1"
            " | tr '\\r' '\\n'"
            f" | {PYTHON} -u -m src.data_quality gold-receipt"
        ),
        do_xcom_push=True,
        skip_on_exit_code=None,
    )
    validate_gold = BashOperator(
        task_id="validate_gold",
        bash_command=f"{PYTHON} -m src.data_quality gold",
        env={"GOLD_RUN_RECEIPT": "{{ ti.xcom_pull(task_ids='build_gold') }}"},
        append_env=True,
        do_xcom_push=False,
        skip_on_exit_code=None,
    )
    publish_serving = BashOperator(
        task_id="publish_serving",
        bash_command=f"{PYTHON} -m src.serving publish",
        env={"GOLD_RUN_RECEIPT": "{{ ti.xcom_pull(task_ids='build_gold') }}"},
        append_env=True,
        do_xcom_push=False,
        skip_on_exit_code=None,
    )

    validate_source >> ingest_bronze >> [transform_requests, transform_responses]
    [transform_requests, transform_responses] >> validate_silver >> build_gold >> validate_gold >> publish_serving

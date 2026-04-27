"""
dag_dbt.py — Daily dbt run + test + docs. Fails DAG if any dbt test fails.
Runs at 10:00 UTC (after dag_transform).
"""
from __future__ import annotations

import logging
import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

logger = logging.getLogger(__name__)

DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "/opt/airflow/dbt")


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


def _run_dbt(command: list[str], cwd: str = DBT_PROJECT_DIR) -> str:
    result = subprocess.run(
        ["dbt"] + command + ["--project-dir", cwd, "--profiles-dir", DBT_PROFILES_DIR],
        capture_output=True,
        text=True,
    )
    logger.info("dbt stdout:\n%s", result.stdout)
    if result.returncode != 0:
        logger.error("dbt stderr:\n%s", result.stderr)
        raise AirflowException(f"dbt {' '.join(command)} failed:\n{result.stderr}")
    return result.stdout


@dag(
    dag_id="dag_dbt",
    schedule="0 10 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["dbt", "daily"],
    description="Run dbt models, tests, and generate docs",
)
def dag_dbt():

    @task()
    def dbt_run() -> str:
        logger.info("Running dbt models...")
        return _run_dbt(["run"])

    @task()
    def dbt_test(run_output: str) -> str:
        logger.info("Running dbt tests...")
        return _run_dbt(["test"])

    @task()
    def dbt_docs_generate(test_output: str) -> str:
        logger.info("Generating dbt docs...")
        return _run_dbt(["docs", "generate"])

    trigger_embed = TriggerDagRunOperator(
        task_id="trigger_embed",
        trigger_dag_id="dag_embed",
        wait_for_completion=True,
        poke_interval=30,
    )

    run_out = dbt_run()
    test_out = dbt_test(run_out)
    dbt_docs_generate(test_out) >> trigger_embed


dag_dbt()

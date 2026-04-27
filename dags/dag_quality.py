"""
dag_quality.py — Data quality gate between dag_transform and dag_dbt.

Triggered by dag_transform after a successful load.  Validates the freshly
loaded stg_postings batch with Great Expectations before allowing dbt to
build mart tables on top of it.

WHY A SEPARATE DAG?
-------------------
A quality gate between transform and dbt enforces the principle: *bad data
must never reach the mart layer*.  If we run dbt on corrupted or empty
staging data, all downstream dashboards and the RAG chatbot will quietly
return wrong answers — far worse than a visible pipeline failure.

Separating this into its own DAG also means:
  - Quality checks can be re-run independently without re-running transform.
  - Future: swap checker.py for a different framework without touching dbt.

TASK FLOW
---------
  run_quality_check → (always) → notify_on_failure (no-op if passed)
                    → (only on pass) → trigger_dbt
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

logger = logging.getLogger(__name__)

SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL", "")


def _on_failure(context: dict) -> None:
    if not SLACK_WEBHOOK_URL:
        return
    import httpx
    task_id = context.get("task_instance").task_id
    dag_id = context.get("dag").dag_id
    try:
        httpx.post(
            SLACK_WEBHOOK_URL,
            json={"text": f":warning: DAG `{dag_id}` task `{task_id}` failed."},
            timeout=5,
        )
    except Exception:
        pass


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": _on_failure,
}


@dag(
    dag_id="dag_quality",
    # schedule=None → only triggered by dag_transform, never runs on its own.
    # This prevents double-runs if dag_transform finishes before 09:30.
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["quality", "daily"],
    description="Great Expectations quality gate between transform and dbt",
)
def dag_quality():

    @task()
    def run_quality_check(ds: str = None) -> dict:
        """
        Run Great Expectations against today's stg_postings batch.

        Returns a dict with the check result (must be JSON-serialisable for
        XCom).  Raises AirflowException if any expectation fails — this stops
        the pipeline at this task and prevents trigger_dbt from running.

        WHAT GETS VALIDATED (see checker.py for the full list):
          - Required columns exist (id, title, company, source, posted_at)
          - id, title, source are never null
          - source is one of: hh.ru, indeed, linkedin
          - id values are unique (dedup sanity check)
          - salary_min >= 0 where present
          - At least 1 row exists (never empty batch)
        """
        from pipelines.quality.checker import run_quality_check as _check

        result = _check(date_str=ds)
        payload = {
            "success": result.success,
            "row_count": result.row_count,
            "passed": result.passed,
            "failed": result.failed,
            "summary": result.summary(),
        }

        if not result.success:
            # Format the failure message for Slack / logs before raising.
            failures_str = "\n".join(f"  • {f}" for f in result.failed)
            message = (
                f"Data quality check FAILED for {ds}.\n"
                f"{result.row_count} rows checked.\n"
                f"Failed expectations:\n{failures_str}"
            )

            # Send Slack alert if configured.
            if SLACK_WEBHOOK_URL:
                import httpx
                try:
                    httpx.post(
                        SLACK_WEBHOOK_URL,
                        json={"text": f":x: {message}"},
                        timeout=5,
                    )
                except Exception as exc:
                    logger.warning("Slack alert failed: %s", exc)

            raise AirflowException(message)

        logger.info("Quality check passed: %s", result.summary())
        return payload

    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_dbt",
        trigger_dag_id="dag_dbt",
        wait_for_completion=True,
        poke_interval=30,
    )

    # trigger_dbt only executes if run_quality_check succeeds.
    # If run_quality_check raises, Airflow marks the task as failed and the
    # downstream TriggerDagRunOperator is automatically skipped.
    run_quality_check() >> trigger_dbt


dag_quality()

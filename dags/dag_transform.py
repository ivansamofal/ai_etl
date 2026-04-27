"""
dag_transform.py — Daily transform: raw JSON → deduplicated → normalized → ClickHouse.
Triggered by dag_ingest.

Week-1 changes:
  - Reads the pipeline watermark at the start and passes it to load_to_clickhouse()
    so the duplicate check only scans rows inserted after the last run.
  - Writes a new watermark after a successful load, establishing the lower bound
    for tomorrow's run.

Week-2 change:
  - Triggers dag_quality instead of dag_dbt directly.
    dag_quality gates on data expectations before dbt runs.
"""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Optional

from airflow.decorators import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

logger = logging.getLogger(__name__)

RAW_DATA_PATH = os.getenv("RAW_DATA_PATH", "/opt/airflow/raw")
PYSPARK_THRESHOLD = int(os.getenv("PYSPARK_THRESHOLD", "100000"))


def _on_failure(context: dict) -> None:
    webhook = os.getenv("SLACK_WEBHOOK_URL", "")
    if not webhook:
        return
    import httpx
    task_id = context.get("task_instance").task_id
    dag_id = context.get("dag").dag_id
    try:
        httpx.post(webhook, json={"text": f":x: DAG `{dag_id}` task `{task_id}` failed."}, timeout=5)
    except Exception:
        pass


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "on_failure_callback": _on_failure,
}


@dag(
    dag_id="dag_transform",
    schedule="0 9 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["transform", "daily"],
    description="Transform raw postings and load to ClickHouse",
)
def dag_transform():

    @task()
    def read_watermark() -> Optional[str]:
        """
        Read the pipeline watermark.

        Returned as an ISO string so it survives Airflow's JSON XCom
        serialisation.  load_to_dwh() converts it back to a datetime and
        passes it to load_to_clickhouse() to narrow the duplicate check.
        """
        from pipelines.transform.watermark import get_watermark

        ts = get_watermark()
        return ts.isoformat() if ts else None

    @task()
    def load_raw(ds: str = None) -> dict:
        """Load all raw JSON files for today's date into a list of posting dicts."""
        date_str = ds or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        all_records: List[dict] = []

        for source in ("hh", "indeed", "linkedin"):
            path = Path(RAW_DATA_PATH) / source / f"{date_str}.json"
            if not path.exists():
                logger.warning("Raw file not found: %s", path)
                continue
            records = json.loads(path.read_text())
            all_records.extend(records)
            logger.info("Loaded %d records from %s", len(records), path)

        logger.info("Total loaded: %d records", len(all_records))
        return {"records": all_records, "date": date_str}

    @task()
    def deduplicate(payload: dict) -> dict:
        """Deduplicate postings using Pandas or PySpark depending on volume."""
        from pipelines.ingest.schema import JobPosting

        records = payload["records"]
        if not records:
            return {"postings": [], "date": payload["date"]}

        postings = []
        for r in records:
            try:
                postings.append(JobPosting.model_validate(r))
            except Exception as exc:
                logger.warning("Skipping invalid record: %s", exc)

        if len(postings) >= PYSPARK_THRESHOLD:
            logger.info("Using PySpark deduplication for %d postings", len(postings))
            from pipelines.transform.deduplicate import deduplicate_spark
            postings = deduplicate_spark(postings)
        else:
            logger.info("Using Pandas deduplication for %d postings", len(postings))
            from pipelines.transform.deduplicate import deduplicate_postings
            postings = deduplicate_postings(postings)

        return {
            "postings": [p.model_dump(mode="json") for p in postings],
            "date": payload["date"],
        }

    @task()
    def normalize_skills(payload: dict) -> dict:
        """Normalize skill strings to canonical forms."""
        from pipelines.ingest.schema import JobPosting
        from pipelines.transform.normalize_skills import normalize_skills as norm

        postings = [JobPosting.model_validate(r) for r in payload["postings"]]
        for p in postings:
            p.skills = norm(p.skills)

        return {
            "postings": [p.model_dump(mode="json") for p in postings],
            "date": payload["date"],
        }

    @task()
    def load_to_dwh(payload: dict, watermark_iso: Optional[str]) -> int:
        """
        Load normalized postings into ClickHouse.

        Passes watermark_iso to load_to_clickhouse() so the duplicate check
        is scoped to rows inserted after the last successful run rather than
        scanning the entire table.
        """
        from pipelines.ingest.schema import JobPosting
        from pipelines.transform.loader import load_to_clickhouse

        watermark_since: Optional[datetime] = (
            datetime.fromisoformat(watermark_iso) if watermark_iso else None
        )
        postings = [JobPosting.model_validate(r) for r in payload["postings"]]
        if not postings:
            logger.info("No postings to load")
            return 0

        count = load_to_clickhouse(postings, watermark_since=watermark_since)
        logger.info("Loaded %d postings to ClickHouse", count)
        return count

    @task()
    def write_watermark(rows_inserted: int) -> None:
        """
        Stamp the current UTC time as the new pipeline watermark.

        This runs AFTER a successful load, so the next ingest + transform run
        will use this timestamp as its lower bound.  If load_to_dwh fails, this
        task is skipped and the old watermark is preserved — ensuring we never
        lose data between runs.
        """
        from pipelines.transform.watermark import set_watermark

        now = datetime.now(timezone.utc)
        set_watermark(now)
        logger.info("Pipeline watermark updated to %s (rows inserted this run: %d)", now, rows_inserted)

    trigger_quality = TriggerDagRunOperator(
        task_id="trigger_quality",
        trigger_dag_id="dag_quality",
        wait_for_completion=True,
        poke_interval=30,
    )

    wm = read_watermark()
    raw = load_raw()
    deduped = deduplicate(raw)
    normalized = normalize_skills(deduped)
    loaded = load_to_dwh(normalized, wm)
    write_watermark(loaded) >> trigger_quality


dag_transform()

"""
dag_ingest.py — Daily job posting ingestion from HH.ru, Indeed, and LinkedIn.
Runs at 08:00 UTC.

Week-1 change: reads the pipeline watermark before fetching so each scraper
only processes postings newer than the last successful load.  This cuts
scraping time on day-2+ runs from "all pages" to "only today's pages".
"""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from airflow.decorators import dag, task
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

logger = logging.getLogger(__name__)

RAW_DATA_PATH = os.getenv("RAW_DATA_PATH", "/opt/airflow/raw")
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL", "")


def _send_slack_alert(context: dict) -> None:
    if not SLACK_WEBHOOK_URL:
        return
    import httpx

    task_instance = context.get("task_instance")
    dag_id = context.get("dag").dag_id
    msg = f":red_circle: DAG `{dag_id}` task `{task_instance.task_id}` failed."
    try:
        httpx.post(SLACK_WEBHOOK_URL, json={"text": msg}, timeout=5)
    except Exception as exc:
        logger.warning("Slack alert failed: %s", exc)


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": _send_slack_alert,
}


@dag(
    dag_id="dag_ingest",
    schedule="0 8 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ingest", "daily"],
    description="Fetch job postings from HH.ru, Indeed, and LinkedIn",
)
def dag_ingest():

    @task()
    def read_watermark() -> Optional[str]:
        """
        Read the pipeline watermark from ClickHouse.

        Returns an ISO-format string (e.g. "2026-04-26T08:05:00+00:00") or
        None on the very first run.  We use a string because Airflow XCom
        serialises values to JSON; datetime objects are not JSON-native.
        """
        from pipelines.transform.watermark import get_watermark

        ts = get_watermark()
        return ts.isoformat() if ts else None

    @task()
    def fetch_hh(since_iso: Optional[str], ds: str = None) -> str:
        """Scrape HH.ru — only pages newer than the watermark."""
        from pipelines.ingest.hh_scraper import fetch_hh_postings_scraper

        since: Optional[datetime] = (
            datetime.fromisoformat(since_iso) if since_iso else None
        )
        date_str = ds or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        output_path = Path(RAW_DATA_PATH) / "hh" / f"{date_str}.json"

        if output_path.exists():
            logger.info("HH.ru raw file already exists: %s — skipping", output_path)
            return str(output_path)

        output_path.parent.mkdir(parents=True, exist_ok=True)
        postings = fetch_hh_postings_scraper(since=since)
        data = [p.model_dump(mode="json") for p in postings]
        output_path.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str))
        logger.info("HH.ru: saved %d postings to %s", len(data), output_path)
        return str(output_path)

    @task()
    def fetch_indeed(since_iso: Optional[str], ds: str = None) -> str:
        """Fetch Indeed RSS — filter out items older than the watermark."""
        from pipelines.ingest.indeed_client import fetch_indeed_postings

        since: Optional[datetime] = (
            datetime.fromisoformat(since_iso) if since_iso else None
        )
        date_str = ds or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        output_path = Path(RAW_DATA_PATH) / "indeed" / f"{date_str}.json"

        if output_path.exists():
            logger.info("Indeed raw file already exists: %s — skipping", output_path)
            return str(output_path)

        output_path.parent.mkdir(parents=True, exist_ok=True)
        postings = fetch_indeed_postings(since=since)
        data = [p.model_dump(mode="json") for p in postings]
        output_path.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str))
        logger.info("Indeed: saved %d postings to %s", len(data), output_path)
        return str(output_path)

    @task()
    def fetch_linkedin(since_iso: Optional[str], ds: str = None) -> str:
        """Scrape LinkedIn — filter out postings older than the watermark."""
        from pipelines.ingest.linkedin_scraper import fetch_linkedin_postings

        since: Optional[datetime] = (
            datetime.fromisoformat(since_iso) if since_iso else None
        )
        date_str = ds or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        output_path = Path(RAW_DATA_PATH) / "linkedin" / f"{date_str}.json"

        if output_path.exists():
            logger.info("LinkedIn raw file already exists: %s — skipping", output_path)
            return str(output_path)

        output_path.parent.mkdir(parents=True, exist_ok=True)
        postings = fetch_linkedin_postings(since=since)
        data = [p.model_dump(mode="json") for p in postings]
        output_path.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str))
        logger.info("LinkedIn: saved %d postings to %s", len(data), output_path)
        return str(output_path)

    @task()
    def validate_schema(hh_path: str, indeed_path: str, linkedin_path: str) -> dict:
        """Validate all raw files against the JobPosting schema."""
        from pipelines.ingest.schema import JobPosting

        stats = {}
        for source, path in [("hh", hh_path), ("indeed", indeed_path), ("linkedin", linkedin_path)]:
            raw = json.loads(Path(path).read_text())
            valid, invalid = 0, 0
            for item in raw:
                try:
                    JobPosting.model_validate(item)
                    valid += 1
                except Exception as exc:
                    logger.warning("[%s] Invalid posting %s: %s", source, item.get("id"), exc)
                    invalid += 1
            stats[source] = {"valid": valid, "invalid": invalid}
            logger.info("[%s] Validation: %d valid, %d invalid", source, valid, invalid)

        return stats

    @task()
    def save_raw(hh_path: str, indeed_path: str, linkedin_path: str, validation_stats: dict) -> dict:
        """Log final stats. Raw files already saved by fetch tasks."""
        total_valid = sum(s["valid"] for s in validation_stats.values())
        total_invalid = sum(s["invalid"] for s in validation_stats.values())
        logger.info(
            "Raw ingestion complete: %d valid, %d invalid. Files: %s, %s, %s",
            total_valid, total_invalid, hh_path, indeed_path, linkedin_path,
        )
        return {
            "hh_path": hh_path,
            "indeed_path": indeed_path,
            "linkedin_path": linkedin_path,
            "stats": validation_stats,
        }

    trigger_transform = TriggerDagRunOperator(
        task_id="trigger_transform",
        trigger_dag_id="dag_transform",
        wait_for_completion=True,
        poke_interval=30,
    )

    # Read watermark first, fan out to all three fetch tasks in parallel,
    # then validate and log before triggering transform.
    wm = read_watermark()
    hh = fetch_hh(wm)
    indeed = fetch_indeed(wm)
    linkedin = fetch_linkedin(wm)
    validated = validate_schema(hh, indeed, linkedin)
    save_raw(hh, indeed, linkedin, validated) >> trigger_transform


dag_ingest()

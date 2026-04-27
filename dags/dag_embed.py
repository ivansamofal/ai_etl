"""
dag_embed — Daily embedding of new postings into pgvector via LlamaIndex + Ollama.
Runs at 11:00 UTC (after dag_dbt). Only processes postings not yet indexed.
"""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List

from airflow.decorators import dag, task

logger = logging.getLogger(__name__)

RAW_DATA_PATH = os.getenv("RAW_DATA_PATH", "/opt/airflow/raw")

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}


@dag(
    dag_id="dag_embed",
    schedule="0 11 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["embed", "rag", "daily"],
    description="Embed new postings into pgvector for RAG",
)
def dag_embed():

    @task()
    def find_new_postings(ds: str = None) -> List[dict]:
        """Load today's raw postings and skip those already indexed."""
        from pipelines.embed.vector_store import get_existing_posting_ids
        from pipelines.ingest.schema import JobPosting

        date_str = ds or datetime.now(timezone.utc).strftime("%Y-%m-%d")
        all_records: List[dict] = []

        for source in ("hh", "indeed", "linkedin"):
            path = Path(RAW_DATA_PATH) / source / f"{date_str}.json"
            if path.exists():
                all_records.extend(json.loads(path.read_text()))

        existing_ids = get_existing_posting_ids()
        new_postings = []
        for r in all_records:
            try:
                p = JobPosting.model_validate(r)
                if p.id not in existing_ids:
                    new_postings.append(p.model_dump(mode="json"))
            except Exception as exc:
                logger.warning("Skipping invalid record: %s", exc)

        logger.info("Found %d new postings to embed", len(new_postings))
        return new_postings

    @task()
    def embed_and_store(new_postings: List[dict]) -> int:
        """Summarize + embed + index postings into LlamaIndex PGVectorStore."""
        if not new_postings:
            logger.info("No new postings to embed")
            return 0

        from pipelines.embed.embedder import embed_postings
        from pipelines.ingest.schema import JobPosting

        postings = [JobPosting.model_validate(r) for r in new_postings]
        count = embed_postings(postings)
        logger.info("Indexed %d postings", count)
        return count

    embed_and_store(find_new_postings())


dag_embed()

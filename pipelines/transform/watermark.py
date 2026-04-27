"""
Watermark tracking for incremental ETL loads.

A watermark is a single DateTime stored in ClickHouse that records the last
time a pipeline stage ran successfully.  The next run reads the watermark and
uses it as a lower bound so it only processes data newer than the last run.

Flow:
  1. dag_ingest reads the watermark → passes it to each scraper as `since`
     so they skip postings older than the last successful load.
  2. dag_transform reads the same watermark → passes it to load_to_clickhouse()
     so the ID-dedup query scans only rows inserted after last run (fast).
  3. dag_transform writes a new watermark after a successful load.
  4. Next day: repeat from step 1 with the updated watermark.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Optional

from clickhouse_driver import Client

from pipelines.config import settings

logger = logging.getLogger(__name__)

# Single key used by all pipeline stages.  Per-source granularity can be added
# later if individual sources start failing independently.
PIPELINE_SOURCE = "pipeline"


def _client() -> Client:
    return Client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        database=settings.clickhouse_db,
        user=settings.clickhouse_user,
        password=settings.clickhouse_password,
    )


def get_watermark(source: str = PIPELINE_SOURCE) -> Optional[datetime]:
    """
    Return the last successful run time for *source*.

    Returns None on the very first run (no watermark exists yet), which tells
    callers to fetch / process everything without a lower-bound filter.
    """
    client = _client()
    rows = client.execute(
        "SELECT watermark "
        "FROM job_market.pipeline_watermarks FINAL "
        "WHERE source = %(source)s",
        {"source": source},
    )
    if not rows:
        logger.info("No watermark found for '%s' — treating as first run", source)
        return None

    ts: datetime = rows[0][0]
    # ClickHouse DateTime has no timezone info; attach UTC explicitly.
    result = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts
    logger.info("Watermark for '%s': %s", source, result)
    return result


def set_watermark(ts: datetime, source: str = PIPELINE_SOURCE) -> None:
    """
    Persist *ts* as the new watermark for *source*.

    Because pipeline_watermarks uses ReplacingMergeTree(updated_at), inserting
    a new row for the same source is safe — ClickHouse will keep only the row
    with the highest updated_at on the next FINAL read.
    """
    client = _client()
    naive_ts = ts.replace(tzinfo=None) if ts.tzinfo else ts
    client.execute(
        "INSERT INTO job_market.pipeline_watermarks (source, watermark) VALUES",
        [{"source": source, "watermark": naive_ts}],
    )
    logger.info("Watermark updated for '%s': %s", source, ts)

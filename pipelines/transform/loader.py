from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import List, Optional

from clickhouse_driver import Client

from pipelines.config import settings
from pipelines.ingest.schema import JobPosting
from pipelines.transform.normalize_skills import normalize_skills

logger = logging.getLogger(__name__)


def _get_client() -> Client:
    return Client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        database=settings.clickhouse_db,
        user=settings.clickhouse_user,
        password=settings.clickhouse_password,
    )


def load_to_clickhouse(
    postings: List[JobPosting],
    watermark_since: Optional[datetime] = None,
) -> int:
    """
    Insert postings into stg_postings and stg_skills. Returns rows inserted.

    watermark_since — when provided, the duplicate check only scans rows whose
    _version (Unix epoch of their insert) is >= this timestamp.  This turns an
    O(total rows) full-table scan into an O(rows since last run) scan, which
    stays fast as the table grows.  On the very first run watermark_since=None
    so epoch_threshold=0 and ALL rows are checked (safe, just slow once).
    """
    if not postings:
        return 0

    client = _get_client()
    epoch_now = int(datetime.now(timezone.utc).timestamp())

    # Normalize skills before loading
    for posting in postings:
        posting.skills = normalize_skills(posting.skills)

    # Time-scoped duplicate check.
    # epoch_threshold=0 on first run → WHERE _version >= 0 matches every row.
    # On subsequent runs it skips rows from older ingestion batches entirely.
    epoch_threshold = int(watermark_since.timestamp()) if watermark_since else 0
    existing_ids = {
        row[0]
        for row in client.execute(
            f"SELECT id FROM {settings.clickhouse_db}.stg_postings "
            "WHERE _version >= %(epoch)s",
            {"epoch": epoch_threshold},
        )
    }

    new_postings = [p for p in postings if p.id not in existing_ids]
    if not new_postings:
        logger.info(
            "All %d postings already exist in ClickHouse — nothing to insert",
            len(postings),
        )
        return 0

    rows = [p.to_clickhouse_row() for p in new_postings]
    for row in rows:
        row["_version"] = epoch_now  # stamp this batch's epoch on every row

    client.execute(
        f"INSERT INTO {settings.clickhouse_db}.stg_postings "
        "(id, title, company, location, remote, remote_worldwide, salary_min, salary_max, "
        "currency, skills, experience_years, description, posted_at, source, _row_hash, _version) VALUES",
        rows,
    )

    # Explode skills into stg_skills
    skill_rows = []
    for posting in new_postings:
        for skill in posting.skills:
            skill_rows.append(
                {
                    "posting_id": posting.id,
                    "skill": skill,
                    "posted_at": posting.posted_at,
                    "source": posting.source,
                }
            )

    if skill_rows:
        client.execute(
            f"INSERT INTO {settings.clickhouse_db}.stg_skills "
            "(posting_id, skill, posted_at, source) VALUES",
            skill_rows,
        )

    skipped = len(postings) - len(new_postings)
    logger.info(
        "Inserted %d postings (%d skipped as duplicates), %d skill rows",
        len(new_postings), skipped, len(skill_rows),
    )
    return len(new_postings)


def refresh_marts(client: Client | None = None) -> None:
    """Rebuild mart tables from stg_postings data."""
    c = client or _get_client()

    # mart_skill_trends
    c.execute(f"TRUNCATE TABLE {settings.clickhouse_db}.mart_skill_trends")
    c.execute(f"""
        INSERT INTO {settings.clickhouse_db}.mart_skill_trends (skill, month, posting_count, avg_salary)
        SELECT
            skill,
            toStartOfMonth(posted_at) AS month,
            count()                   AS posting_count,
            avg(
                arrayElement([salary_min, salary_max], 1 + (salary_min IS NULL))
            )                         AS avg_salary
        FROM {settings.clickhouse_db}.stg_skills s
        JOIN {settings.clickhouse_db}.stg_postings p ON s.posting_id = p.id
        GROUP BY skill, month
    """)

    # mart_remote_trends
    c.execute(f"TRUNCATE TABLE {settings.clickhouse_db}.mart_remote_trends")
    c.execute(f"""
        INSERT INTO {settings.clickhouse_db}.mart_remote_trends (month, remote_pct)
        SELECT
            toStartOfMonth(posted_at) AS month,
            100.0 * countIf(remote = 1) / count() AS remote_pct
        FROM {settings.clickhouse_db}.stg_postings
        GROUP BY month
    """)

    logger.info("Marts refreshed")

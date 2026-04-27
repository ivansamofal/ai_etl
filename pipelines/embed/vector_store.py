from __future__ import annotations

from typing import Set

import psycopg2

from pipelines.config import settings


def _get_conn():
    return psycopg2.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
    )


def get_existing_posting_ids() -> Set[str]:
    """Return posting IDs already indexed in the LlamaIndex vector store table."""
    conn = _get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT DISTINCT ref_doc_id FROM li_job_postings WHERE ref_doc_id IS NOT NULL"
            )
            return {row[0] for row in cur.fetchall()}
    except Exception:
        # Table may not exist yet on first run
        return set()
    finally:
        conn.close()

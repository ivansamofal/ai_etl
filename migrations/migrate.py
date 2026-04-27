#!/usr/bin/env python3
"""
Simple migration runner.
Tracks applied migrations in:
  - ClickHouse: job_market.schema_migrations
  - PostgreSQL:  public.schema_migrations

Usage:
  python migrations/migrate.py            # run all pending
  python migrations/migrate.py --dry-run  # show what would run
"""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
logger = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).parent


# ─── ClickHouse ───────────────────────────────────────────────────────────────

def _ch_client():
    from pipelines.config import settings
    from clickhouse_driver import Client
    return Client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        user=settings.clickhouse_user,
        password=settings.clickhouse_password,
    )


def _ch_ensure_migrations_table(client) -> None:
    client.execute("""
        CREATE TABLE IF NOT EXISTS job_market.schema_migrations (
            version     String,
            applied_at  DateTime DEFAULT now()
        ) ENGINE = ReplacingMergeTree()
        ORDER BY version
    """)


def _ch_applied(client) -> set:
    rows = client.execute(
        "SELECT version FROM job_market.schema_migrations FINAL"
    )
    return {r[0] for r in rows}


def _ch_run(dry_run: bool) -> None:
    client = _ch_client()
    _ch_ensure_migrations_table(client)
    applied = _ch_applied(client)

    files = sorted((MIGRATIONS_DIR / "clickhouse").glob("V*.sql"))
    pending = [f for f in files if f.stem not in applied]

    if not pending:
        logger.info("ClickHouse: no pending migrations")
        return

    for f in pending:
        logger.info("ClickHouse: %s %s", "would apply" if dry_run else "applying", f.name)
        if dry_run:
            continue
        sql = f.read_text()
        for statement in [s.strip() for s in sql.split(";") if s.strip()]:
            client.execute(statement)
        client.execute(
            "INSERT INTO job_market.schema_migrations (version) VALUES",
            [{"version": f.stem}],
        )
        logger.info("ClickHouse: applied %s", f.name)


# ─── PostgreSQL ───────────────────────────────────────────────────────────────

def _pg_conn():
    from pipelines.config import settings
    import psycopg2
    return psycopg2.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
    )


def _pg_ensure_migrations_table(conn) -> None:
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS schema_migrations (
                version    TEXT PRIMARY KEY,
                applied_at TIMESTAMPTZ DEFAULT NOW()
            )
        """)
    conn.commit()


def _pg_applied(conn) -> set:
    with conn.cursor() as cur:
        cur.execute("SELECT version FROM schema_migrations")
        return {r[0] for r in cur.fetchall()}


def _pg_run(dry_run: bool) -> None:
    conn = _pg_conn()
    _pg_ensure_migrations_table(conn)
    applied = _pg_applied(conn)

    files = sorted((MIGRATIONS_DIR / "postgres").glob("V*.sql"))
    pending = [f for f in files if f.stem not in applied]

    if not pending:
        logger.info("PostgreSQL: no pending migrations")
        conn.close()
        return

    for f in pending:
        logger.info("PostgreSQL: %s %s", "would apply" if dry_run else "applying", f.name)
        if dry_run:
            conn.close()
            continue
        with conn.cursor() as cur:
            cur.execute(f.read_text())
            cur.execute(
                "INSERT INTO schema_migrations (version) VALUES (%s)", (f.stem,)
            )
        conn.commit()
        logger.info("PostgreSQL: applied %s", f.name)

    conn.close()


# ─── Entrypoint ───────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--db", choices=["clickhouse", "postgres", "all"], default="all")
    args = parser.parse_args()

    errors = []

    if args.db in ("clickhouse", "all"):
        try:
            _ch_run(args.dry_run)
        except Exception as exc:
            logger.error("ClickHouse migration failed: %s", exc)
            errors.append(exc)

    if args.db in ("postgres", "all"):
        try:
            _pg_run(args.dry_run)
        except Exception as exc:
            logger.error("PostgreSQL migration failed: %s", exc)
            errors.append(exc)

    if errors:
        sys.exit(1)


if __name__ == "__main__":
    main()

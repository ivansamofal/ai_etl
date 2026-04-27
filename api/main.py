from __future__ import annotations

import logging

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from api.routers import analytics, chat, profile

logging.basicConfig(level=logging.INFO)

app = FastAPI(
    title="Job Market Intelligence API",
    description="RAG chatbot + analytics on job postings",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(analytics.router)
app.include_router(chat.router)
app.include_router(profile.router)


@app.get("/health", tags=["health"])
def health() -> dict:
    return {"status": "ok", "service": "job-market-intelligence"}


@app.get("/health/db", tags=["health"])
def health_db() -> dict:
    from pipelines.config import settings

    result: dict = {}

    # ClickHouse
    try:
        from clickhouse_driver import Client
        ch = Client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            database=settings.clickhouse_db,
            user=settings.clickhouse_user,
            password=settings.clickhouse_password,
        )
        [(row_count,)] = ch.execute(f"SELECT count() FROM {settings.clickhouse_db}.stg_postings FINAL")
        result["clickhouse"] = {"status": "ok", "stg_postings_count": row_count}
    except Exception as exc:
        result["clickhouse"] = {"status": "error", "detail": str(exc)}

    # PostgreSQL
    try:
        import psycopg2
        conn = psycopg2.connect(
            host=settings.postgres_host, port=settings.postgres_port,
            dbname=settings.postgres_db, user=settings.postgres_user,
            password=settings.postgres_password,
        )
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM posting_embeddings")
            (embed_count,) = cur.fetchone()
        conn.close()
        result["postgres"] = {"status": "ok", "embeddings_count": embed_count}
    except Exception as exc:
        result["postgres"] = {"status": "error", "detail": str(exc)}

    return result

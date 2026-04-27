-- PostgreSQL + pgvector initialization

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE IF NOT EXISTS posting_embeddings (
    id              SERIAL PRIMARY KEY,
    posting_id      TEXT NOT NULL UNIQUE,
    title           TEXT NOT NULL,
    company         TEXT NOT NULL,
    summary_text    TEXT NOT NULL,
    embedding       vector(1536),
    skill_tags      TEXT[]          DEFAULT '{}',
    salary_min      FLOAT,
    salary_max      FLOAT,
    currency        TEXT,
    remote          BOOLEAN         DEFAULT FALSE,
    posted_at       TIMESTAMPTZ,
    source          TEXT,
    created_at      TIMESTAMPTZ     DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_embedding_hnsw
    ON posting_embeddings USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);

CREATE INDEX IF NOT EXISTS idx_posting_embeddings_posted_at
    ON posting_embeddings (posted_at DESC);

CREATE INDEX IF NOT EXISTS idx_posting_embeddings_remote
    ON posting_embeddings (remote);

CREATE INDEX IF NOT EXISTS idx_posting_embeddings_skill_tags
    ON posting_embeddings USING gin (skill_tags);

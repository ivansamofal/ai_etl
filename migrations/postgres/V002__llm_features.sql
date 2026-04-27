-- V002: Tables for user profile, cover letters, and LlamaIndex vector store

CREATE TABLE IF NOT EXISTS user_profiles (
    id         SERIAL PRIMARY KEY,
    cv_text    TEXT        NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS cover_letters (
    id         SERIAL PRIMARY KEY,
    posting_id TEXT        NOT NULL UNIQUE,
    title      TEXT        NOT NULL DEFAULT '',
    company    TEXT        NOT NULL DEFAULT '',
    content    TEXT        NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_cover_letters_posting_id ON cover_letters (posting_id);

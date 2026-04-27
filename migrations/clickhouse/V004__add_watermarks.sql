-- Week 1: Incremental load support.

-- Watermark table: one row per named source, tracks last successful run.
-- ReplacingMergeTree(updated_at) keeps the row with the highest updated_at,
-- so re-inserting the same source name safely overwrites the old watermark.
CREATE TABLE IF NOT EXISTS job_market.pipeline_watermarks
(
    source      String,
    watermark   DateTime,
    updated_at  DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY source;

-- _version stores the Unix epoch (seconds) of the INSERT that wrote each row.
-- Used in loader.py to do a time-scoped deduplication check instead of a full
-- table scan: WHERE _version >= last_watermark_epoch.
-- Existing rows default to 0 — on the first run after this migration they are
-- treated as "ancient" and are re-checked once, then never again.
ALTER TABLE job_market.stg_postings
    ADD COLUMN IF NOT EXISTS _version UInt64 DEFAULT 0;

ALTER TABLE job_market.stg_postings
    ADD COLUMN IF NOT EXISTS remote_worldwide UInt8 DEFAULT 0;

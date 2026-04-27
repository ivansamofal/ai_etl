{{
  config(
    materialized='table',
    engine='ReplacingMergeTree(_row_hash)',
    order_by='(source, id)',
    partition_by='toYYYYMM(posted_at)'
  )
}}

SELECT
    id,
    title,
    company,
    location,
    remote,
    remote_worldwide,
    salary_min,
    salary_max,
    currency,
    skills,
    experience_years,
    description,
    posted_at,
    source,
    ingested_at,
    _row_hash
FROM {{ source('job_market_raw', 'stg_postings') }}
WHERE id IS NOT NULL
  AND title != ''
  AND company != ''

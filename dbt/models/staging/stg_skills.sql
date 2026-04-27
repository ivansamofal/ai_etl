{{
  config(
    materialized='table',
    engine='MergeTree()',
    order_by='(posting_id, skill)',
    partition_by='toYYYYMM(posted_at)'
  )
}}

SELECT
    posting_id,
    skill,
    posted_at,
    source
FROM {{ source('job_market_raw', 'stg_skills') }}
WHERE posting_id IS NOT NULL
  AND skill != ''

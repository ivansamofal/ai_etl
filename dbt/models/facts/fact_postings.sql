{{
  config(
    materialized='table',
    engine='ReplacingMergeTree()',
    order_by='(source, posting_id)',
    partition_by='toYYYYMM(posted_at)'
  )
}}

SELECT
    p.id                                       AS posting_id,
    p.title,
    cityHash64(lower(trim(p.company)))         AS company_id,
    cityHash64(lower(trim(p.location)))        AS location_id,
    p.remote,
    p.salary_min,
    p.salary_max,
    p.currency,
    p.experience_years,
    p.posted_at,
    p.source,
    p.ingested_at
FROM {{ ref('stg_postings') }} p

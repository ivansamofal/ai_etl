{{
  config(
    materialized='table',
    engine='ReplacingMergeTree(updated_at)',
    order_by='company_id'
  )
}}

SELECT
    cityHash64(lower(trim(company))) AS company_id,
    company                          AS name,
    ''                               AS industry,
    CASE
        WHEN count() > 50  THEN 'large'
        WHEN count() > 10  THEN 'mid'
        ELSE                    'small'
    END                              AS size_estimate,
    max(ingested_at)                 AS updated_at
FROM {{ ref('stg_postings') }}
GROUP BY company

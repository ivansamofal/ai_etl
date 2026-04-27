{{
  config(
    materialized='table',
    engine='ReplacingMergeTree()',
    order_by='location_id'
  )
}}

SELECT
    cityHash64(lower(trim(location))) AS location_id,
    location                          AS city,
    ''                                AS country,
    CASE
        WHEN lower(location) LIKE '%remote%' THEN 'remote'
        WHEN lower(location) LIKE '%us%' OR lower(location) LIKE '%usa%' THEN 'north-america'
        WHEN lower(location) LIKE '%uk%' OR lower(location) LIKE '%london%' THEN 'europe'
        WHEN lower(location) LIKE '%germany%' OR lower(location) LIKE '%berlin%' THEN 'europe'
        ELSE 'other'
    END AS region
FROM {{ ref('stg_postings') }}
GROUP BY location

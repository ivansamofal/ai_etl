{{
  config(
    materialized='table',
    engine='MergeTree()',
    order_by='(posting_id, skill_id)',
    partition_by='toYYYYMM(posted_at)'
  )
}}

SELECT
    s.posting_id,
    cityHash64(lower(s.skill)) AS skill_id,
    s.posted_at
FROM {{ ref('stg_skills') }} s

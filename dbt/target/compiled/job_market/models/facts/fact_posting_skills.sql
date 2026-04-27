

SELECT
    s.posting_id,
    cityHash64(lower(s.skill)) AS skill_id,
    s.posted_at
FROM `job_market`.`stg_skills` s
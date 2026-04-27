

SELECT
    posting_id,
    skill,
    posted_at,
    source
FROM `job_market`.`stg_skills`
WHERE posting_id IS NOT NULL
  AND skill != ''
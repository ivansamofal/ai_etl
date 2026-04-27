
  
    
    
    
        
         


        
  

  insert into `job_market`.`mart_skill_trends__dbt_backup`
        ("skill", "month", "posting_count", "avg_salary", "mom_growth_pct")

WITH monthly AS (
    SELECT
        ds.skill_name                        AS skill,
        toStartOfMonth(fp.posted_at)         AS month,
        count()                              AS posting_count,
        avgIf(
            (fp.salary_min + fp.salary_max) / 2,
            fp.salary_min IS NOT NULL AND fp.salary_max IS NOT NULL
        )                                    AS avg_salary
    FROM `job_market`.`fact_posting_skills` fps
    JOIN `job_market`.`fact_postings`       fp  ON fps.posting_id = fp.posting_id
    JOIN `job_market`.`dim_skills`          ds  ON fps.skill_id   = ds.skill_id
    GROUP BY skill, month
),

with_lag AS (
    SELECT
        *,
        lagInFrame(posting_count) OVER (
            PARTITION BY skill
            ORDER BY month ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS prev_count
    FROM monthly
)

SELECT
    skill,
    month,
    posting_count,
    avg_salary,
    CASE
        WHEN prev_count > 0
        THEN round(100.0 * (posting_count - prev_count) / prev_count, 2)
        ELSE NULL
    END AS mom_growth_pct
FROM with_lag
ORDER BY skill, month
  
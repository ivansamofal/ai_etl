
  
    
    
    
        
         


        
  

  insert into `job_market`.`mart_remote_trends__dbt_backup`
        ("month", "remote_pct", "top_remote_skills")

WITH monthly_stats AS (
    SELECT
        toStartOfMonth(fp.posted_at)                             AS month,
        100.0 * countIf(fp.remote = 1) / count()                AS remote_pct,
        topKIf(5)(ds.skill_name, fp.remote = 1)                  AS top_remote_skills
    FROM `job_market`.`fact_postings`         fp
    JOIN `job_market`.`fact_posting_skills`   fps ON fp.posting_id = fps.posting_id
    JOIN `job_market`.`dim_skills`            ds  ON fps.skill_id  = ds.skill_id
    GROUP BY month
)

SELECT * FROM monthly_stats
ORDER BY month DESC
  
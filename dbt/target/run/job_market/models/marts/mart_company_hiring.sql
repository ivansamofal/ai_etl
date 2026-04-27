
  
    
    
    
        
         


        
  

  insert into `job_market`.`mart_company_hiring__dbt_backup`
        ("company", "month", "open_roles", "avg_salary", "top_skills")

SELECT
    dc.name                                                      AS company,
    toStartOfMonth(fp.posted_at)                                 AS month,
    count()                                                      AS open_roles,
    avgIf(
        (fp.salary_min + fp.salary_max) / 2,
        fp.salary_min IS NOT NULL AND fp.salary_max IS NOT NULL
    )                                                            AS avg_salary,
    topK(5)(ds.skill_name)                                       AS top_skills
FROM `job_market`.`fact_postings`         fp
JOIN `job_market`.`dim_companies`         dc  ON fp.company_id  = dc.company_id
JOIN `job_market`.`fact_posting_skills`   fps ON fp.posting_id  = fps.posting_id
JOIN `job_market`.`dim_skills`            ds  ON fps.skill_id   = ds.skill_id
GROUP BY company, month
ORDER BY month DESC, open_roles DESC
  
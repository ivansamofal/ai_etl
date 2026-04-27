
  
    
    
    
        
         


        
  

  insert into `job_market`.`mart_salary_bands__dbt_backup`
        ("skill_combination", "experience_level", "p25_salary", "p50_salary", "p75_salary")

SELECT
    ds.skill_name                                           AS skill_combination,
    CASE
        WHEN fp.experience_years < 2  THEN 'junior'
        WHEN fp.experience_years < 5  THEN 'mid'
        ELSE                               'senior'
    END                                                     AS experience_level,
    quantile(0.25)(
        (fp.salary_min + fp.salary_max) / 2
    )                                                       AS p25_salary,
    quantile(0.50)(
        (fp.salary_min + fp.salary_max) / 2
    )                                                       AS p50_salary,
    quantile(0.75)(
        (fp.salary_min + fp.salary_max) / 2
    )                                                       AS p75_salary
FROM `job_market`.`fact_postings`         fp
JOIN `job_market`.`fact_posting_skills`   fps ON fp.posting_id = fps.posting_id
JOIN `job_market`.`dim_skills`            ds  ON fps.skill_id  = ds.skill_id
WHERE fp.salary_min IS NOT NULL
  AND fp.salary_max IS NOT NULL
  AND fp.experience_years IS NOT NULL
GROUP BY skill_combination, experience_level
  
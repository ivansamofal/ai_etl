
  
    
    
    
        
         


        
  

  insert into `job_market`.`fact_posting_skills__dbt_backup`
        ("posting_id", "skill_id", "posted_at")

SELECT
    s.posting_id,
    cityHash64(lower(s.skill)) AS skill_id,
    s.posted_at
FROM `job_market`.`stg_skills` s
  
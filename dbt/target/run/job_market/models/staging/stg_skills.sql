
  
    
    
    
        
         


        
  

  insert into `job_market`.`stg_skills__dbt_backup`
        ("posting_id", "skill", "posted_at", "source")

SELECT
    posting_id,
    skill,
    posted_at,
    source
FROM `job_market`.`stg_skills`
WHERE posting_id IS NOT NULL
  AND skill != ''
  
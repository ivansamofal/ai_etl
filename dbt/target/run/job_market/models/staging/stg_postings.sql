
  
    
    
    
        
         


        
  

  insert into `job_market`.`stg_postings__dbt_backup`
        ("id", "title", "company", "location", "remote", "remote_worldwide", "salary_min", "salary_max", "currency", "skills", "experience_years", "description", "posted_at", "source", "ingested_at", "_row_hash")

SELECT
    id,
    title,
    company,
    location,
    remote,
    remote_worldwide,
    salary_min,
    salary_max,
    currency,
    skills,
    experience_years,
    description,
    posted_at,
    source,
    ingested_at,
    _row_hash
FROM `job_market`.`stg_postings`
WHERE id IS NOT NULL
  AND title != ''
  AND company != ''
  
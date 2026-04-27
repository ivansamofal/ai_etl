
  
    
    
    
        
         


        
  

  insert into `job_market`.`fact_postings__dbt_backup`
        ("posting_id", "title", "company_id", "location_id", "remote", "salary_min", "salary_max", "currency", "experience_years", "posted_at", "source", "ingested_at")

SELECT
    p.id                                       AS posting_id,
    p.title,
    cityHash64(lower(trim(p.company)))         AS company_id,
    cityHash64(lower(trim(p.location)))        AS location_id,
    p.remote,
    p.salary_min,
    p.salary_max,
    p.currency,
    p.experience_years,
    p.posted_at,
    p.source,
    p.ingested_at
FROM `job_market`.`stg_postings` p
  
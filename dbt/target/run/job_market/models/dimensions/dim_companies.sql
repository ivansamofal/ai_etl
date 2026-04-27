
  
    
    
    
        
         


        
  

  insert into `job_market`.`dim_companies__dbt_backup`
        ("company_id", "name", "industry", "size_estimate", "updated_at")

SELECT
    cityHash64(lower(trim(company))) AS company_id,
    company                          AS name,
    ''                               AS industry,
    CASE
        WHEN count() > 50  THEN 'large'
        WHEN count() > 10  THEN 'mid'
        ELSE                    'small'
    END                              AS size_estimate,
    max(ingested_at)                 AS updated_at
FROM `job_market`.`stg_postings`
GROUP BY company
  
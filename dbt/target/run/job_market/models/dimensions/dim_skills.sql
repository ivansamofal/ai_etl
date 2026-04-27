
  
    
    
    
        
         


        
  

  insert into `job_market`.`dim_skills__dbt_backup`
        ("skill_id", "skill_name", "category")

WITH ranked AS (
    SELECT
        cityHash64(lower(skill)) AS skill_id,
        skill                    AS skill_name,
        CASE
            WHEN skill IN ('python', 'java', 'scala', 'go', 'sql') THEN 'language'
            WHEN skill IN ('spark', 'airflow', 'kafka', 'flink', 'hadoop', 'hive',
                           'dbt', 'pandas', 'elasticsearch', 'redis', 'mongodb') THEN 'framework'
            WHEN skill IN ('aws', 'gcp', 'azure') THEN 'cloud'
            ELSE 'tool'
        END AS category
    FROM `job_market`.`stg_skills`
    GROUP BY skill
)

SELECT * FROM ranked
  
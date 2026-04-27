
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select experience_level
from `job_market`.`mart_salary_bands`
where experience_level is null



  
  
    ) dbt_internal_test

    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select skill_combination
from `job_market`.`mart_salary_bands`
where skill_combination is null



  
  
    ) dbt_internal_test
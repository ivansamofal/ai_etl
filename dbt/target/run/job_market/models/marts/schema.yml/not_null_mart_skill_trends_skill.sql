
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select skill
from `job_market`.`mart_skill_trends`
where skill is null



  
  
    ) dbt_internal_test
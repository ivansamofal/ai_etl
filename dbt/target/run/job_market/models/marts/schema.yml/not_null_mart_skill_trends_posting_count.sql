
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select posting_count
from `job_market`.`mart_skill_trends`
where posting_count is null



  
  
    ) dbt_internal_test
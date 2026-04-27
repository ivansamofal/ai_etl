
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select remote_pct
from `job_market`.`mart_remote_trends`
where remote_pct is null



  
  
    ) dbt_internal_test
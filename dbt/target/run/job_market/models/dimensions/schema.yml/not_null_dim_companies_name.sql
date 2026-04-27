
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select name
from `job_market`.`dim_companies`
where name is null



  
  
    ) dbt_internal_test
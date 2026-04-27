
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select company
from `job_market`.`mart_company_hiring`
where company is null



  
  
    ) dbt_internal_test

    
    

with all_values as (

    select
        experience_level as value_field,
        count(*) as n_records

    from `job_market`.`mart_salary_bands`
    group by experience_level

)

select *
from all_values
where value_field not in (
    'junior','mid','senior'
)



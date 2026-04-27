
    
    

select
    location_id as unique_field,
    count(*) as n_records

from `job_market`.`dim_locations`
where location_id is not null
group by location_id
having count(*) > 1



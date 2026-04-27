
    
    

select
    month as unique_field,
    count(*) as n_records

from `job_market`.`mart_remote_trends`
where month is not null
group by month
having count(*) > 1



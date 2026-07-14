{{ config(materialized="table") }}

select
    scraped_date,
    source,
    count(*)                                                    as jobs_scraped,
    count(*) filter (where level = 'Senior')                    as senior_count,
    count(*) filter (where level = 'Middle')                    as middle_count,
    count(*) filter (where level = 'Junior')                    as junior_count,
    count(*) filter (where salary_raw is not null
                       and salary_raw != 'Thỏa thuận')          as disclosed_salary_count
from {{ ref("silver_jobs") }}
where is_it_job = true
group by scraped_date, source
order by scraped_date desc, source

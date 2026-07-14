{{ config(materialized="table") }}

with skills_exploded as (
    select
        unnest(skills) as skill,
        scraped_date
    from {{ ref("silver_jobs") }}
    where is_it_job = true
      and skills is not null
      and array_length(skills, 1) > 0
),

counted as (
    select
        skill,
        count(*)                        as job_count,
        count(distinct scraped_date)    as days_seen
    from skills_exploded
    where trim(skill) != ''
    group by skill
)

select
    skill,
    job_count,
    days_seen,
    round(job_count * 100.0 / sum(job_count) over (), 2) as pct_of_jobs
from counted
order by job_count desc

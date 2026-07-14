{{ config(materialized="table") }}

with base as (
    select
        coalesce(level, 'Unknown') as level,
        scraped_date
    from {{ ref("silver_jobs") }}
    where is_it_job = true
),

counted as (
    select
        level,
        count(*)                        as job_count,
        count(distinct scraped_date)    as days_seen
    from base
    group by level
)

select
    level,
    job_count,
    days_seen,
    round(job_count * 100.0 / sum(job_count) over (), 2) as pct_of_total
from counted
order by job_count desc

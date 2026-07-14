{{ config(materialized="table") }}

with base as (
    select
        company,
        source,
        level,
        skills,
        scraped_date
    from {{ ref("silver_jobs") }}
    where is_it_job = true
      and company is not null
      and trim(company) != ''
),

aggregated as (
    select
        company,
        source,
        count(*)                                            as open_positions,
        count(distinct scraped_date)                        as active_days,
        -- Flatten all skills across postings into one sorted list
        array_agg(distinct s order by s)
            filter (where s is not null and s != '')       as all_skills,
        -- Level breakdown
        count(*) filter (where level = 'Senior')           as senior_count,
        count(*) filter (where level = 'Middle')           as middle_count,
        count(*) filter (where level = 'Junior')           as junior_count,
        max(scraped_date)                                  as last_seen_date
    from base
    -- unnest skills to deduplicate, then re-aggregate
    left join lateral unnest(skills) as s on true
    group by company, source
)

select
    company,
    source,
    open_positions,
    active_days,
    all_skills,
    senior_count,
    middle_count,
    junior_count,
    last_seen_date
from aggregated
order by open_positions desc, company

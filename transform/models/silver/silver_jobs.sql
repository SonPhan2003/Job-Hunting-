{{ config(materialized="table") }}

with bronze as (
    select
        id                                              as bronze_id,
        source,
        source_id,
        job_url,
        scraped_at,
        raw_data
    from {{ source("public", "bronze_jobs") }}
),

parsed as (
    select
        bronze_id,
        source,
        source_id,

        -- Core fields from JSONB
        raw_data->>'title'                              as title,
        raw_data->>'company'                            as company,
        raw_data->>'location'                           as location,
        -- Nullify unresolved RSC ref pointers (e.g. "$29a") left in old bronze rows
        case
            when raw_data->>'salary_raw' like '$%' then null
            when raw_data->>'salary_raw' = ''      then null
            else raw_data->>'salary_raw'
        end                                             as salary_raw,
        raw_data->>'job_url'                            as job_url,
        raw_data->>'job_type'                           as job_type,
        raw_data->>'experience'                         as experience,
        raw_data->>'contract_type'                      as contract_type,

        -- Level: normalize from level field, fall back to inference from title
        case
            -- Explicit Vietnamese level values from TopDev
            when raw_data->>'level' in ('Trưởng phòng', 'Trưởng phòng, Trưởng Nhóm') then 'Manager'
            when raw_data->>'level' in ('Trưởng Nhóm', 'Trưởng Nhóm, Senior')         then 'Lead'
            when lower(raw_data->>'level') like '%intern%'                     then 'Intern'
            when lower(raw_data->>'level') like '%fresher%'                    then 'Fresher'
            when lower(raw_data->>'level') like '%senior%'                     then 'Senior'
            when lower(raw_data->>'level') like '%middle%'
              or lower(raw_data->>'level') like '%mid%'                        then 'Middle'
            when lower(raw_data->>'level') like '%junior%'
              or lower(raw_data->>'level') like '%entry%'                      then 'Junior'
            when lower(raw_data->>'level') like '%lead%'
              or lower(raw_data->>'level') like '%principal%'
              or lower(raw_data->>'level') like '%principle%'
              or lower(raw_data->>'level') like '%staff%'                      then 'Lead'
            when lower(raw_data->>'level') like '%manager%'
              or lower(raw_data->>'level') like '%director%'                   then 'Manager'
            when lower(raw_data->>'level') like '%all level%'
              or lower(raw_data->>'level') like '%any level%'
              or lower(raw_data->>'level') like '%not specified%'               then 'All Levels'
            when raw_data->>'level' is not null
              and raw_data->>'level' != ''                                      then 'Unknown'
            -- Inferred from title (level field absent/empty)
            when lower(raw_data->>'title') like '%senior%'
              or lower(raw_data->>'title') like '%sr.%'                        then 'Senior'
            when lower(raw_data->>'title') like '%principal%'
              or lower(raw_data->>'title') like '%principle%'                  then 'Senior'
            when lower(raw_data->>'title') like '%middle%'
              or lower(raw_data->>'title') like '% mid %'
              or lower(raw_data->>'title') like '%mid-%'                       then 'Middle'
            when lower(raw_data->>'title') like '%intern%'                     then 'Intern'
            when lower(raw_data->>'title') like '%fresher%'                    then 'Fresher'
            when lower(raw_data->>'title') like '%junior%'
              or lower(raw_data->>'title') like '%entry level%'                then 'Junior'
            when lower(raw_data->>'title') like '%lead%'                       then 'Lead'
            when lower(raw_data->>'title') like '%manager%'
              or lower(raw_data->>'title') like '%director%'
              or lower(raw_data->>'title') like '%trưởng phòng%'
              or lower(raw_data->>'title') like '%trưởng nhóm%'                then 'Manager'
            else null
        end                                             as level,

        -- level_source: distinguishes reliable field vs inferred value
        case
            when (raw_data->>'level') is not null
              and (raw_data->>'level') != ''                                    then 'field'
            when lower(raw_data->>'title') like '%senior%'
              or lower(raw_data->>'title') like '%sr.%'
              or lower(raw_data->>'title') like '%principal%'
              or lower(raw_data->>'title') like '%principle%'
              or lower(raw_data->>'title') like '%middle%'
              or lower(raw_data->>'title') like '% mid %'
              or lower(raw_data->>'title') like '%mid-%'
              or lower(raw_data->>'title') like '%junior%'
              or lower(raw_data->>'title') like '%fresher%'
              or lower(raw_data->>'title') like '%entry level%'
              or lower(raw_data->>'title') like '%lead%'
              or lower(raw_data->>'title') like '%manager%'
              or lower(raw_data->>'title') like '%director%'
              or lower(raw_data->>'title') like '%trưởng phòng%'
              or lower(raw_data->>'title') like '%trưởng nhóm%'                then 'inferred_from_title'
            else 'unknown'
        end                                             as level_source,

        -- Skills: JSONB array → Postgres text[]
        array(
            select s
            from jsonb_array_elements_text(raw_data->'skills') as s
        )                                               as skills,

        -- Dates: raw_data stores posted_at as DD-MM-YYYY string
        case
            when raw_data->>'posted_at' ~ '^\d{2}-\d{2}-\d{4}$'
                then to_timestamp(raw_data->>'posted_at', 'DD-MM-YYYY')
            when raw_data->>'posted_at' ~ '^\d{4}-\d{2}-\d{2}'
                then (raw_data->>'posted_at')::timestamptz
            else null
        end                                             as posted_at,
        scraped_at::date                                as scraped_date,
        scraped_at                                      as first_seen_at,

        -- IT job classification (whitelist title keywords, blacklist non-IT)
        {{ is_it_job("raw_data->>'title'") }}           as is_it_job,

        -- Dedup key
        md5(source || '|' || source_id)                as job_hash

    from bronze
),

deduped as (
    -- Keep only the most recent scrape per (source, source_id)
    select distinct on (source, source_id)
        *
    from parsed
    order by source, source_id, first_seen_at desc
)

select * from deduped

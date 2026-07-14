{% macro is_it_job(title_col) %}
(
    -- Tier 1: Strong technical keywords — always IT, blacklist cannot override.
    -- Covers "Technical Leader (Japanese N4+)", "Architect (.NET)", etc.
    (
        lower({{ title_col }}) like '%technical%'
        or lower({{ title_col }}) like '%architect%'
        or lower({{ title_col }}) like '%developer%'
        or lower({{ title_col }}) like '%engineer%'
        or lower({{ title_col }}) like '%devops%'
        or lower({{ title_col }}) like '%software%'
        or lower({{ title_col }}) like '%lập trình%'
        or lower({{ title_col }}) like '%phát triển phần mềm%'
        or lower({{ title_col }}) like '%kỹ sư phần mềm%'
        or lower({{ title_col }}) like '%kỹ sư dữ liệu%'
        or lower({{ title_col }}) like '%quản trị hệ thống%'
        or lower({{ title_col }}) like '%an toàn thông tin%'
        or lower({{ title_col }}) like '%an ninh mạng%'
        -- BA-IT: match dù có dấu ngoặc/gạch ngang bao quanh 'it'
        or lower({{ title_col }}) like '%ba-it%'
        or lower({{ title_col }}) like '%(it)%'
        or lower({{ title_col }}) like '%[it]%'
        -- Database/system operations
        or lower({{ title_col }}) like '%vận hành cơ sở dữ liệu%'
    )

    or

    -- Tier 2: General IT keywords — only IT if blacklist does not match.
    (
        (
            lower({{ title_col }}) like '%data%'
            or lower({{ title_col }}) like '% it %'
            or lower({{ title_col }}) like 'it %'
            or lower({{ title_col }}) like '%tester%'
            or lower({{ title_col }}) like '%qa%'
            or lower({{ title_col }}) like '%backend%'
            or lower({{ title_col }}) like '%frontend%'
            or lower({{ title_col }}) like '%fullstack%'
            or lower({{ title_col }}) like '%full-stack%'
            or lower({{ title_col }}) like '%mobile%'
            or lower({{ title_col }}) like '%android%'
            or lower({{ title_col }}) like '%ios%'
            or lower({{ title_col }}) like '%cloud%'
            or lower({{ title_col }}) like '%security%'
            or lower({{ title_col }}) like '%network%'
            or lower({{ title_col }}) like '%sysadmin%'
            or lower({{ title_col }}) like '%system admin%'
            or lower({{ title_col }}) like '%database%'
            or lower({{ title_col }}) like '%dba%'
            or lower({{ title_col }}) like '%analyst%'
            or lower({{ title_col }}) like '%scrum%'
            or lower({{ title_col }}) like '%product owner%'
            or lower({{ title_col }}) like '%tech lead%'
            or lower({{ title_col }}) like '%platform%'
            or lower({{ title_col }}) like '%infrastructure%'
            or lower({{ title_col }}) like '%machine learning%'
            or lower({{ title_col }}) like '%ai%'
            or lower({{ title_col }}) like '%mlops%'
            or lower({{ title_col }}) like '%blockchain%'
            or lower({{ title_col }}) like '%embedded%'
            or lower({{ title_col }}) like '%firmware%'
            or lower({{ title_col }}) like '%ux%'
            or lower({{ title_col }}) like '%ui%'
            or lower({{ title_col }}) like '%product manager%'
        )
        and not (
            lower({{ title_col }}) like '%ngân hàng%'
            or lower({{ title_col }}) like '%tài chính%'
            or lower({{ title_col }}) like '%kế toán%'
            or lower({{ title_col }}) like '%tiếng hàn%'
            or lower({{ title_col }}) like '%tiếng nhật%'
            or lower({{ title_col }}) like '%tiếng anh%'
            or lower({{ title_col }}) like '%bảo hiểm%'
            or lower({{ title_col }}) like '%nhân sự%'
            or lower({{ title_col }}) like '%hành chính%'
            or lower({{ title_col }}) like '%kinh doanh%'
            or lower({{ title_col }}) like '%sales%'
            or lower({{ title_col }}) like '%marketing%'
            or lower({{ title_col }}) like '%korean%'
            or lower({{ title_col }}) like '%japanese%'
            or lower({{ title_col }}) like '%phiên dịch%'
            or lower({{ title_col }}) like '%biên dịch%'
            or lower({{ title_col }}) like '%kho%'
            or lower({{ title_col }}) like '%logistics%'
            or lower({{ title_col }}) like '%vận hành%'
            or lower({{ title_col }}) like '%chăm sóc khách hàng%'
            or lower({{ title_col }}) like '%customer service%'
        )
    )
)
{% endmacro %}

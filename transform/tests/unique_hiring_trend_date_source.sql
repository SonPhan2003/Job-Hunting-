-- Singular test: (scraped_date, source) must be unique in gold_hiring_trend.
-- Returns rows that violate uniqueness — test passes when this query returns 0 rows.
select scraped_date, source, count(*) as cnt
from {{ ref("gold_hiring_trend") }}
group by scraped_date, source
having count(*) > 1

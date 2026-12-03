select pcp_assumption, threshold_mm, lead_from, count(*) as cnt
from {{ ref('mart_hit_rate_by_lead') }}
group by pcp_assumption, threshold_mm, lead_from
having count(*) > 1

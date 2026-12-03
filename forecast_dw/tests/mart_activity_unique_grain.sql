select pcp_assumption, threshold_mm, activity_type, lead_from, count(*) as cnt
from {{ ref('mart_activity_reliability') }}
group by pcp_assumption, threshold_mm, activity_type, lead_from
having count(*) > 1

select pcp_assumption, threshold_mm, activity_type, lead_from
from {{ ref('mart_activity_reliability') }}
where hits + misses + false_alarms + correct_negatives <> n_activities

select pcp_assumption, threshold_mm, lead_from, n_windows,
       hits + misses + false_alarms + correct_negatives as cells_sum
from {{ ref('mart_hit_rate_by_lead') }}
where hits + misses + false_alarms + correct_negatives <> n_windows

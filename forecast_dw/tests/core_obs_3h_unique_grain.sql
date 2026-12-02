select stn_id, window_end, count(*) as cnt
from {{ ref('core_obs_3h') }}
group by stn_id, window_end
having count(*) > 1

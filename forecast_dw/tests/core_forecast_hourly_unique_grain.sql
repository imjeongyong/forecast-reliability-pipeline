select stn_id, issued_at, target_at, count(*) as cnt
from {{ ref('core_forecast_hourly') }}
group by stn_id, issued_at, target_at
having count(*) > 1

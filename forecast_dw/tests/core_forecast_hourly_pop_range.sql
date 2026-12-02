select stn_id, issued_at, target_at, pop
from {{ ref('core_forecast_hourly') }}
where pop is null or pop not between 0 and 100

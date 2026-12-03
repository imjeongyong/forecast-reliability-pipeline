select stn_id, issued_at, window_end, count(*) as cnt
from {{ ref('core_forecast_3h') }}
group by stn_id, issued_at, window_end
having count(*) > 1

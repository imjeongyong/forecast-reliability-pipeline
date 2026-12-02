with src as (

    select stn_id, tm, rn
    from {{ source('raw', 'asos_hourly') }}
    where extract(hour from tm::timestamp)::int % 3 = 0

)

select
    stn_id,
    tm::timestamp at time zone 'Asia/Seoul' - interval '3 hours' as window_start,
    tm::timestamp at time zone 'Asia/Seoul'                      as window_end,
    rn as rn_raw,
    case
        when rn is null or rn = '' then 0
        else rn::numeric
    end as rn_mm
from src

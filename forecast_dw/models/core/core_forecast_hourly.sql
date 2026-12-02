with src as (

    select base_date, base_time, nx, ny, category, fcst_date, fcst_time, fcst_value
    from {{ source('raw', 'vilage_fcst') }}
    where category in ('PCP', 'POP', 'PTY')

),

pivoted as (

    select
        base_date, base_time, nx, ny, fcst_date, fcst_time,
        max(fcst_value) filter (where category = 'PCP') as pcp_raw,
        max(fcst_value) filter (where category = 'POP') as pop_raw,
        max(fcst_value) filter (where category = 'PTY') as pty_raw
    from src
    group by base_date, base_time, nx, ny, fcst_date, fcst_time

),

timed as (

    select
        p.*,
        to_timestamp(base_date || base_time, 'YYYYMMDDHH24MI')::timestamp
            at time zone 'Asia/Seoul' as issued_at,
        to_timestamp(fcst_date || fcst_time, 'YYYYMMDDHH24MI')::timestamp
            at time zone 'Asia/Seoul' as target_at
    from pivoted p

)

select
    s.stn_id,
    t.issued_at,
    t.target_at,
    (extract(epoch from t.target_at - t.issued_at) / 3600)::int as lead_hours,
    t.pcp_raw,
    case
        when t.pcp_raw = '강수없음'            then 0
        when t.pcp_raw = '1mm 미만'            then 0.5
        when t.pcp_raw ~ '^[0-9.]+mm$'         then replace(t.pcp_raw, 'mm', '')::numeric
        when t.pcp_raw ~ '^[0-9.]+$'           then t.pcp_raw::numeric
    end as pcp_mm,
    t.pop_raw::int as pop,
    t.pty_raw::int as pty
from timed t
left join {{ ref('stations') }} s
    on s.nx = t.nx and s.ny = t.ny

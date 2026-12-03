with hourly as (

    select
        stn_id,
        issued_at,
        target_at,
        pcp_raw,
        pcp_mm,
        -- 이 시간이 속한 3시간 창의 끝 시각 (00·03·…·21시 KST)
        date_trunc('hour', target_at at time zone 'Asia/Seoul')
            + ((3 - extract(hour from target_at at time zone 'Asia/Seoul')::int % 3) % 3) * interval '1 hour'
            as window_end_kst
    from {{ ref('core_forecast_hourly') }}

)

select
    stn_id,
    issued_at,
    window_end_kst at time zone 'Asia/Seoul' - interval '3 hours' as window_start,
    window_end_kst at time zone 'Asia/Seoul'                      as window_end,
    (extract(epoch from (window_end_kst at time zone 'Asia/Seoul' - interval '3 hours') - issued_at) / 3600)::int
        as lead_hours,
    sum(pcp_mm)  as pcp_sum_mm,
    sum(case when pcp_raw = '1mm 미만' then 0 else pcp_mm end) as pcp_sum_mm_low,
    count(*)     as hours_in_window
from hourly
group by stn_id, issued_at, window_end_kst

with obs_w as (
    select
        stn_id,
        (window_start at time zone 'Asia/Seoul')::date                  as d,
        extract(hour from window_start at time zone 'Asia/Seoul')::int  as h,
        rn_mm
    from {{ ref('core_obs_3h') }}
),

fc_w as (
    select
        stn_id, issued_at,
        (window_start at time zone 'Asia/Seoul')::date                  as d,
        extract(hour from window_start at time zone 'Asia/Seoul')::int  as h,
        pcp_sum_mm, pcp_sum_mm_low
    from {{ ref('core_forecast_3h') }}
    where hours_in_window = 3
),

obs_act as (
    select o.stn_id, o.d, a.activity_id,
           max(o.rn_mm) as obs_max_mm
    from obs_w o
    join {{ ref('activities') }} a
      on o.h >= a.start_hour and o.h + 3 <= a.start_hour + a.duration_h
    group by o.stn_id, o.d, a.activity_id, a.duration_h
    having count(*) = a.duration_h / 3
),

fc_act as (
    select f.stn_id, f.issued_at, f.d, a.activity_id, a.activity_type,
           (extract(epoch from (f.d + make_interval(hours => a.start_hour))
               at time zone 'Asia/Seoul' - f.issued_at) / 3600)::int as lead_hours,
           max(f.pcp_sum_mm)     as fc_max_mm,
           max(f.pcp_sum_mm_low) as fc_max_mm_low
    from fc_w f
    join {{ ref('activities') }} a
      on f.h >= a.start_hour and f.h + 3 <= a.start_hour + a.duration_h
    group by f.stn_id, f.issued_at, f.d, a.activity_id, a.activity_type, a.start_hour, a.duration_h
    having count(*) = a.duration_h / 3
),

judged as (
    select
        p.pcp_assumption,
        t.threshold_mm,
        f.activity_type,
        ((f.lead_hours - 1) / 6) * 6 + 1 as lead_from,
        case when p.pcp_assumption = 'low' then f.fc_max_mm_low
             else f.fc_max_mm end >= t.threshold_mm as fc_rain,
        o.obs_max_mm >= t.threshold_mm             as obs_rain
    from fc_act f
    join obs_act o
      on o.stn_id = f.stn_id and o.d = f.d and o.activity_id = f.activity_id
    cross join (values (1.0), (3.0)) as t(threshold_mm)
    cross join (values ('mid'), ('low')) as p(pcp_assumption)
),

counted as (
    select
        pcp_assumption, threshold_mm, activity_type, lead_from,
        lead_from + 5 as lead_to,
        count(*)                                             as n_activities,
        count(*) filter (where fc_rain and obs_rain)         as hits,
        count(*) filter (where not fc_rain and obs_rain)     as misses,
        count(*) filter (where fc_rain and not obs_rain)     as false_alarms,
        count(*) filter (where not fc_rain and not obs_rain) as correct_negatives
    from judged
    group by pcp_assumption, threshold_mm, activity_type, lead_from
)

select
    *,
    hits + misses as n_rain_obs,
    round((hits + correct_negatives)::numeric / nullif(n_activities, 0), 3) as accuracy,
    round(hits::numeric / nullif(hits + misses, 0), 3)                      as pod,
    round(hits::numeric / nullif(hits + false_alarms, 0), 3)                as one_minus_far,
    round(hits::numeric / nullif(hits + misses + false_alarms, 0), 3)       as csi
from counted

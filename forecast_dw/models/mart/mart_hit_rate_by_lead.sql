with fc as (
    select stn_id, window_end, lead_hours, pcp_sum_mm, pcp_sum_mm_low
    from {{ ref('core_forecast_3h')}}
    where hours_in_window = 3
),

joined as (
    select f.lead_hours, f.pcp_sum_mm, pcp_sum_mm_low, o.rn_mm
    from fc f
    join {{ ref('core_obs_3h')}} o
        on o.stn_id = f.stn_id
        and o.window_end = f.window_end
),

judged as (
    select
        a.pcp_assumption,
        t.threshold_mm,
        ((j.lead_hours - 1) / 6) * 6 + 1 as lead_from,
        case when a.pcp_assumption = 'low' then j.pcp_sum_mm_low
             else j.pcp_sum_mm end >= t.threshold_mm as fc_rain,
        j.rn_mm >= t.threshold_mm as obs_rain
    from joined j
    cross join (values (1.0), (3.0)) as t(threshold_mm)
    cross join (values ('mid'), ('low')) as a(pcp_assumption)
),

counted as (
    select
        pcp_assumption,
        threshold_mm,
        lead_from,
        lead_from + 5 as lead_to,
        count(*)                                             as n_windows,
        count(*) filter (where fc_rain and obs_rain)         as hits,
        count(*) filter (where not fc_rain and obs_rain)     as misses,
        count(*) filter (where fc_rain and not obs_rain)     as false_alarms,
        count(*) filter (where not fc_rain and not obs_rain) as correct_negatives
    from judged
    group by pcp_assumption, threshold_mm, lead_from
)

select
    *,
    hits + misses as n_rain_obs,
    round((hits + correct_negatives)::numeric / nullif(n_windows, 0), 3)   as accuracy,
    round(hits::numeric / nullif(hits + misses, 0), 3)                     as pod,
    round(hits::numeric / nullif(hits + false_alarms, 0), 3)               as one_minus_far,
    round(hits::numeric / nullif(hits + misses + false_alarms, 0), 3)      as csi
from counted

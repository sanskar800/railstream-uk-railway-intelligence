-- Delay gained or recovered at each report, relative to the same train's previous report
-- (docs/metrics.md §3). Shared by gold.delay_hotspots and gold.reactionary_delay, so both answers
-- use one definition. Ephemeral: inlined into each consumer.
-- Covers the rebuild window plus one day before it (reactionary clusters crossing midnight)
-- and after an explicit end; reads one more day of silver so lag() sees each train's
-- previous report (ADR-018).
with ordered as (
    select
        m.*,
        coalesce(o.is_passenger, false) and m.headcode_class in ('1', '2', '9') as is_passenger,
        lag(m.delay_wtt_min) over train as previous_delay,
        lag(m.actual_ts) over train as previous_ts,
        -- Position in that total order: "later in the journey" for gold.incident_events.
        row_number() over train as report_seq
    from {{ ref('stg_movements') }} as m
    left join {{ ref('operators') }} as o on o.sector_code = m.toc_id
    where {{ silver_window('m.actual_ts', before_days=2) }}
    -- A TOTAL order: ~43 k report pairs a day share actual and planned time (an arrival and
    -- departure, or two points in one minute). Left unordered, lag() could pick either and
    -- the same silver could give different gold (findings F34). Arrival before departure,
    -- then TRUST's queue order, then event_key, which is unique.
    window train as (
        partition by m.train_id
        order by m.actual_ts, m.planned_ts, case when m.event_type = 'ARRIVAL' then 0 else 1 end,
            m.msg_queue_ts, m.event_key
    )
)

, changes as (
select
    *,
    -- A train's first report starts its journey: if it is a departure, the train left late and
    -- that lateness was created there (97.7 % of such reports are at the origin named by the
    -- train's activation, findings F33); a first ARRIVAL gains nothing (where its delay arose is
    -- unknown). A gap of more than 6 hours means the train_id was reused (its last two
    -- characters are the day of month): start afresh.
    previous_delay is null or actual_ts - previous_ts > interval 6 hours as starts_journey,
    case
        when previous_delay is null or actual_ts - previous_ts > interval 6 hours
            then case when planned_event_type = 'DEPARTURE' then greatest(delay_wtt_min, 0) else 0 end
        else delay_wtt_min - previous_delay
    end as delay_change,
    timezone('Europe/London', actual_ts) as actual_local
from ordered
),

thresholded as (
select
    *,
    -- Steps under the threshold are minute-rounding noise (findings F33): 56 % of raw gains
    -- were +1 steps, nearly all recovered again. delay_change keeps the raw step.
    case when delay_change >= {{ var('delay_step_threshold_min') }} then delay_change else 0 end
        as delay_gained_min,
    case when delay_change <= -{{ var('delay_step_threshold_min') }} then -delay_change else 0 end
        as delay_recovered_min
from changes
)

select * from thresholded
where cast(actual_local as date) >= {{ rebuild_from() }} - interval 1 day
{%- if rebuild_to() %}
  and cast(actual_local as date) < {{ rebuild_to() }} + interval 1 day
{%- endif %}

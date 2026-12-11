-- gold.incident_events: every delay event inside each incident cluster, in order, and where
-- each delayed train carried its delay afterwards (docs/metrics.md §6b). The detail behind
-- one gold.reactionary_delay row: the map replays it train by train (the ripple), and
-- "Why was my train late?" finds a train's own events here.
-- Same clusters as gold.reactionary_delay (both read int_cluster_events); key
-- (loc_stanox, cluster_start, event_seq). An INFERENCE, not official attribution.
-- "Afterwards" follows the same train's journey from the event to its latest report so far
-- (6-hour gap = new journey, as in int_delay_changes). For a train still running, the latest
-- report is where it is now, not its destination; the rebuild every 15 minutes moves it on.

with journeys as (
    select
        *,
        sum(case when starts_journey then 1 else 0 end) over (
            partition by train_id order by report_seq rows unbounded preceding
        ) as journey_seq
    from {{ ref('int_delay_changes') }}
),

progress as (
    -- Gains and recoveries up to and including each report, for "after this event" below.
    select
        train_id,
        report_seq,
        journey_seq,
        sum(delay_gained_min) over upto as gained_so_far,
        sum(delay_recovered_min) over upto as recovered_so_far
    from journeys
    window upto as (partition by train_id, journey_seq order by report_seq rows unbounded preceding)
),

journey_end as (
    select
        train_id,
        journey_seq,
        arg_max(loc_stanox, report_seq) as last_stanox,
        arg_max(location_name, report_seq) as last_location_name,
        arg_max(crs, report_seq) as last_crs,
        arg_max(actual_ts, report_seq) as last_ts,
        arg_max(delay_wtt_min, report_seq) as last_delay_min,
        arg_max(delay_gbtt_min, report_seq) as last_delay_gbtt_min,
        sum(delay_gained_min) as journey_gained_min,
        sum(delay_recovered_min) as journey_recovered_min
    from journeys
    group by train_id, journey_seq
)

select
    e.loc_stanox,
    e.location_name,
    e.crs,
    e.cluster_start,
    cast(e.cluster_start_local as date) as local_date,
    e.event_seq,
    e.train_id,
    substr(e.train_id, 3, 4) as headcode,
    e.toc_id,
    e.is_passenger,
    e.is_primary_train,
    e.actual_ts as event_ts,
    e.gain_min,
    e.delay_wtt_min as delay_min,  -- the train's lateness after this event
    j.last_stanox,
    j.last_location_name,
    j.last_crs,
    j.last_ts,
    j.last_delay_min,
    j.last_delay_gbtt_min,  -- against the public timetable, if the last report is a passenger stop
    j.journey_gained_min - p.gained_so_far as later_gain_min,
    j.journey_recovered_min - p.recovered_so_far as later_recovered_min
from {{ ref('int_cluster_events') }} as e
join progress as p on p.train_id = e.train_id and p.report_seq = e.report_seq
join journey_end as j on j.train_id = p.train_id and j.journey_seq = p.journey_seq
where {{ in_rebuild_window('cast(e.cluster_start_local as date)') }}

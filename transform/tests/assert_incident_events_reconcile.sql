{{ config(tags=['heavy']) }}  -- full builds only (every 3 h, ADR-020)
-- gold.incident_events (every event) adds up to gold.reactionary_delay (one row per cluster):
-- same clusters, same primary train and delay, same reactionary trains and minutes. Both read
-- int_cluster_events, so a mismatch means one of them drifted from the shared definition.
-- The two are built a few seconds apart from live silver: only clusters closed 3 hours before
-- the newest event are compared, and a late correction may change at most 0.1 % of them.
with cutoff as (
    select max(event_ts) - interval 3 hours as ts from {{ ref('incident_events') }}
    where {{ in_rebuild_window('local_date') }}
),
events as (
    select
        loc_stanox,
        cluster_start,
        count(*) as delay_events,
        any_value(headcode) filter (where event_seq = 1) as primary_headcode,
        any_value(gain_min) filter (where event_seq = 1) as primary_delay_min,
        count(distinct train_id) filter (where not is_primary_train) as reactionary_trains,
        coalesce(sum(gain_min) filter (where not is_primary_train), 0) as reactionary_delay_min
    from {{ ref('incident_events') }}
    where {{ in_rebuild_window('local_date') }}
    group by loc_stanox, cluster_start
),
clusters as (
    select
        loc_stanox,
        cluster_start,
        delay_events,
        substr(primary_train_id, 3, 4) as primary_headcode,
        primary_delay_min,
        reactionary_trains,
        reactionary_delay_min
    from {{ ref('reactionary_delay') }}
    where {{ in_rebuild_window('local_date') }}
      and cluster_end < (select ts from cutoff)
),
compared as (
    select
        c.loc_stanox,
        e.loc_stanox is null
        or e.delay_events <> c.delay_events
        or e.primary_headcode <> c.primary_headcode
        or e.primary_delay_min <> c.primary_delay_min
        or e.reactionary_trains <> c.reactionary_trains
        or e.reactionary_delay_min <> c.reactionary_delay_min as differs
    from clusters as c
    left join events as e using (loc_stanox, cluster_start)
)
select count(*) filter (where differs) as differing_clusters, count(*) as clusters
from compared
having count(*) filter (where differs) > greatest(5, 0.001 * count(*))

-- gold.reactionary_delay: incident clusters per location (docs/metrics.md §6, heuristic v2).
-- An INFERENCE, not official attribution: TRUST records where time was lost, never why.
-- The clustering rules live in int_cluster_events (shared with gold.incident_events); this
-- model sums each cluster: the first event's gain is the primary delay, other trains' gains
-- are reactionary (the primary train gaining again in its own cluster counts as neither).
-- Clusters are computed over the window plus the day before it, and only those starting
-- inside the window are kept, so a cluster crossing midnight is never cut in two (ADR-018).
-- Limitations (shown wherever the metric is): misses knock-on delay at OTHER locations, can
-- merge independent problems at busy junctions, ignores unit and crew links between services.

select
    loc_stanox,
    any_value(location_name) as location_name,
    any_value(crs) as crs,
    cluster_start,
    max(actual_ts) as cluster_end,
    cast(min(actual_local) as date) as local_date,
    extract(hour from min(actual_local)) as local_hour,
    any_value(train_id) filter (where event_seq = 1) as primary_train_id,
    any_value(gain_min) filter (where event_seq = 1) as primary_delay_min,
    count(distinct train_id) filter (where not is_primary_train) as reactionary_trains,
    coalesce(sum(gain_min) filter (where not is_primary_train), 0) as reactionary_delay_min,
    coalesce(sum(gain_min) filter (where not is_primary_train and is_passenger), 0)
        as passenger_reactionary_delay_min,
    count(*) as delay_events
from {{ ref('int_cluster_events') }}
group by loc_stanox, cluster_start
having {{ in_rebuild_window('cast(min(actual_local) as date)') }}

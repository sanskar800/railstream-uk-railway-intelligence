-- Delay events grouped into incident clusters at their location (docs/metrics.md §6,
-- heuristic v2): one row per event, with its cluster and its place in it. The ONE definition
-- behind gold.reactionary_delay (one row per cluster) and gold.incident_events (every event),
-- so the summary and the ripple can never disagree.
--   1. a delay event is a report gaining >= 3 minutes;
--   2. a cluster at a location starts with a delay event and stays open while further delay
--      events occur there within 30 minutes of the previous one;
--   2b. a cluster lasts at most 2 hours: it is split into 2-hour windows counted from its first
--      event, each window a cluster with its own primary train (findings F30);
--   3. the first event's train is the primary train; other trains' gains are reactionary.
-- Events are ordered by time, then train, then the train's own report order (report_seq):
-- a total order, so the same silver always picks the same primary (findings F34).
{% set gap_minutes = 30 %}
{% set max_cluster_minutes = 120 %}

with events as (
    select
        loc_stanox,
        location_name,
        crs,
        train_id,
        toc_id,
        is_passenger,
        actual_ts,
        actual_local,
        report_seq,
        delay_wtt_min,
        delay_gained_min as gain_min
    from {{ ref('int_delay_changes') }}
    where delay_gained_min > 0  -- a step of 3+ minutes (var delay_step_threshold_min)
),

marked as (
    select
        *,
        case
            when lag(actual_ts) over loc is null
                or actual_ts - lag(actual_ts) over loc > interval {{ gap_minutes }} minutes
                then 1
            else 0
        end as starts_cluster
    from events
    window loc as (partition by loc_stanox order by actual_ts, train_id, report_seq)
),

numbered as (
    select
        *,
        sum(starts_cluster) over (
            partition by loc_stanox order by actual_ts, train_id, report_seq
            rows unbounded preceding
        ) as cluster_seq
    from marked
),

windowed as (
    select
        *,
        floor(
            epoch(actual_ts - min(actual_ts) over (partition by loc_stanox, cluster_seq))
            / ({{ max_cluster_minutes }} * 60)
        ) as window_seq
    from numbered
),

sequenced as (
    select
        *,
        min(actual_ts) over cluster as cluster_start,
        max(actual_ts) over cluster as cluster_end,
        min(actual_local) over cluster as cluster_start_local,
        row_number() over (cluster order by actual_ts, train_id, report_seq) as event_seq
    from windowed
    window cluster as (partition by loc_stanox, cluster_seq, window_seq)
)

select
    *,
    train_id = first_value(train_id) over (
        partition by loc_stanox, cluster_start order by event_seq
    ) as is_primary_train
from sequenced

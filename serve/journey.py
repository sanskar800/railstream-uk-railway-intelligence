"""One train's journey and the facts behind "Why was my train late?" (tasks 12c.1, 12c.1b).

The reports come from silver for ONE train (a few dozen rows); the delay changes use the same
rules as dbt's int_delay_changes (docs/metrics.md §3): the same scope filters, the same total
order, a 6-hour gap starts a new journey, a first DEPARTURE gains its lateness (a late start),
and only steps of 3+ minutes count as delay gained or recovered. Gold is not used for the
changes because storing every report for every train would rewrite ~2 M rows every 15 minutes;
instead each loss is matched to its event in gold.incident_events, which says whether the
train was inside an incident and who opened it. A loss that gold does not have (yet) is shown
without an incident and flagged, never guessed. Thresholds: transform/dbt_project.yml (a unit
test keeps them equal).
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from serve.gold import EVENTS
from serve.lake import LIVE_SILVER

SILVER = LIVE_SILVER  # Iceberg; the nightly copy (RECENT_SILVER) for days it covers, ADR-020
LONDON = ZoneInfo("Europe/London")
STEP_MIN = 3  # var delay_step_threshold_min
IMPLAUSIBLE_MIN = 720  # var implausible_delay_min
RUNS_UNTIL = time(12)  # the next morning: long enough for a sleeper to arrive


def day_window(day: date) -> tuple[datetime, datetime]:
    """UTC bounds from the start of the UK day to noon the next day: every report of a train that
    started that day (two daily partitions of silver)."""
    start = datetime.combine(day, time(0), LONDON)
    end = datetime.combine(day + timedelta(days=1), RUNS_UNTIL, LONDON)
    return start, end


def day_digits(day: date) -> str:
    """A TRUST train_id ends with the day of the month its journey was activated for
    (121Y07M6 + 18): which day a train belongs to, even if it left after midnight. Reused only
    a month later, outside any window here."""
    return f"{day.day:02d}"


def search(q, day: date, headcode: str, operators: dict, silver: str = SILVER) -> list[dict]:
    """Trains that ran as `headcode` and started on `day`: headcodes are not unique (three
    1Y07s ran on 18 Nov 2026), so the person chooses by route and time."""
    start, end = day_window(day)
    rows = q(
        f"""
        SELECT train_id, any_value(toc_id) AS toc_id, count(*) AS reports,
               arg_min(location_name, actual_ts) AS origin, arg_min(crs, actual_ts) AS origin_crs,
               min(actual_ts) AS first_ts,
               arg_max(location_name, actual_ts) AS destination,
               arg_max(crs, actual_ts) AS destination_crs, max(actual_ts) AS last_ts
        FROM {silver}
        WHERE actual_ts >= ? AND actual_ts < ? AND headcode = ?
          AND substr(train_id, 9, 2) = ?
        GROUP BY train_id ORDER BY first_ts
        """,
        [start, end, headcode.upper(), day_digits(day)],
    )
    return [
        {
            "train_id": r["train_id"],
            "headcode": r["train_id"][2:6],
            "operator": operators.get(r["toc_id"]),
            "origin": {"name": r["origin"], "crs": r["origin_crs"], "time": r["first_ts"]},
            "destination": {
                "name": r["destination"],
                "crs": r["destination_crs"],
                "time": r["last_ts"],
            },
            "reports": r["reports"],
        }
        for r in rows
    ]


def warm(q, day: date) -> None:
    """Read the day's train codes so silver's files stay in DuckDB's cache: today's partition is
    hundreds of small files until the nightly compaction, and a cold search took ~4.5 s."""
    start, end = day_window(day)
    q(
        f"SELECT count(DISTINCT train_id) AS trains FROM {SILVER} "
        "WHERE actual_ts >= ? AND actual_ts < ?",
        [start, end],
    )


REPORTS_SQL = f"""
WITH reports AS (
    SELECT event_type, planned_event_type, actual_ts, planned_ts, gbtt_ts, loc_stanox,
           location_name, crs, platform, toc_id, delay_min,
           CASE WHEN gbtt_ts IS NOT NULL
                THEN CAST(round((epoch(actual_ts) - epoch(gbtt_ts)) / 60) AS INTEGER)
           END AS public_delay_min,
           lag(delay_min) OVER w AS previous_delay,
           lag(actual_ts) OVER w AS previous_ts,
           row_number() OVER w AS report_seq
    FROM {{silver}}
    WHERE actual_ts >= ? AND actual_ts < ? AND headcode = ? AND train_id = ?
      -- the scope filters of stg_movements (metrics.md §2)
      AND variation_status <> 'OFF ROUTE' AND planned_ts IS NOT NULL
      AND NOT identity_unresolved AND abs(delay_min) < {IMPLAUSIBLE_MIN}
    -- the total order of int_delay_changes (findings F34)
    WINDOW w AS (ORDER BY actual_ts, planned_ts,
                 CASE WHEN event_type = 'ARRIVAL' THEN 0 ELSE 1 END, msg_queue_ts, event_key)
),
marked AS (
    SELECT *, previous_delay IS NULL OR actual_ts - previous_ts > INTERVAL 6 HOUR
              AS starts_journey
    FROM reports
)
SELECT *,
       CASE WHEN starts_journey
            THEN CASE WHEN planned_event_type = 'DEPARTURE' THEN greatest(delay_min, 0) ELSE 0 END
            ELSE delay_min - previous_delay
       END AS delay_change,
       sum(CASE WHEN starts_journey THEN 1 ELSE 0 END)
           OVER (ORDER BY report_seq ROWS UNBOUNDED PRECEDING) AS journey_seq
FROM marked ORDER BY report_seq
"""

# The train's events in gold, each with a summary of the incident it belongs to.
INCIDENTS_SQL = f"""
WITH mine AS (
    SELECT loc_stanox, cluster_start, event_ts, event_seq, is_primary_train
    FROM {EVENTS} WHERE local_date BETWEEN ? AND ? AND train_id = ?
),
clusters AS (
    SELECT loc_stanox, cluster_start,
           any_value(headcode) FILTER (WHERE event_seq = 1) AS primary_headcode,
           any_value(gain_min) FILTER (WHERE event_seq = 1) AS primary_gain_min,
           count(DISTINCT train_id) AS trains,
           coalesce(sum(gain_min) FILTER (WHERE NOT is_primary_train), 0) AS knock_on_min,
           max(event_ts) AS cluster_end
    FROM {EVENTS}
    WHERE local_date BETWEEN ? AND ?
      AND (loc_stanox, cluster_start) IN (SELECT loc_stanox, cluster_start FROM mine)
    GROUP BY loc_stanox, cluster_start
)
SELECT m.*, c.primary_headcode, c.primary_gain_min, c.trains, c.knock_on_min, c.cluster_end
FROM mine AS m JOIN clusters AS c USING (loc_stanox, cluster_start)
"""


def _role(event: dict) -> str:
    if event["is_primary_train"]:
        return "started" if event["event_seq"] == 1 else "started_earlier"
    return "caught"


def journey(
    q, train_id: str, day: date, places: dict, operators: dict, silver: str = SILVER
) -> dict | None:
    if train_id[8:10] != day_digits(day):
        return None  # this train_id belongs to another day
    start, end = day_window(day)
    # headcode as well as train_id: the copy is sorted by headcode, so this skips row groups.
    rows = q(REPORTS_SQL.format(silver=silver), [start, end, train_id[2:6], train_id])
    if not rows:
        return None
    # The first journey in the window (a gap of over 6 hours would start another, as in gold).
    chosen = [r for r in rows if r["journey_seq"] == rows[0]["journey_seq"]]

    around = [day - timedelta(days=1), day + timedelta(days=1)]
    events = q(INCIDENTS_SQL, [*around, train_id, *around])
    by_report = {(e["loc_stanox"], e["event_ts"]): e for e in events}

    stops, losses, recoveries = [], [], []
    for r in chosen:
        lat, lon = places.get(r["loc_stanox"], (None, None))
        gained = r["delay_change"] if r["delay_change"] >= STEP_MIN else 0
        recovered = -r["delay_change"] if r["delay_change"] <= -STEP_MIN else 0
        stop = {
            "seq": r["report_seq"],
            "stanox": r["loc_stanox"],
            "name": r["location_name"],
            "crs": r["crs"],
            "event": r["event_type"],
            "planned": r["planned_ts"],
            "public": r["gbtt_ts"],
            "actual": r["actual_ts"],
            "platform": r["platform"],
            "delay_min": r["delay_min"],
            "public_delay_min": r["public_delay_min"],
            "gained_min": gained,
            "recovered_min": recovered,
            "latitude": lat,
            "longitude": lon,
            "on_map": lat is not None,
        }
        stops.append(stop)
        if gained:
            e = by_report.get((r["loc_stanox"], r["actual_ts"]))
            losses.append(
                {
                    "seq": r["report_seq"],
                    "stanox": r["loc_stanox"],
                    "name": r["location_name"],
                    "crs": r["crs"],
                    "time": r["actual_ts"],
                    "gain_min": gained,
                    "delay_min": r["delay_min"],
                    "late_start": bool(r["starts_journey"]),
                    "in_gold": e is not None,
                    "incident": None
                    if e is None
                    else {
                        "stanox": e["loc_stanox"],
                        "cluster_start": e["cluster_start"],
                        "cluster_end": e["cluster_end"],
                        "role": _role(e),
                        "primary_headcode": e["primary_headcode"],
                        "primary_gain_min": e["primary_gain_min"],
                        "trains": e["trains"],
                        "knock_on_min": e["knock_on_min"],
                    },
                }
            )
        if recovered:
            recoveries.append(
                {
                    "seq": r["report_seq"],
                    "name": r["location_name"],
                    "crs": r["crs"],
                    "time": r["actual_ts"],
                    "recovered_min": recovered,
                }
            )

    first, last = chosen[0], chosen[-1]
    # How the final lateness (working timetable) adds up: where the journey started, the losses
    # and recoveries of 3+ minutes, and the rest in smaller steps.
    start_delay = first["delay_min"]
    lost = sum(x["gain_min"] for x in losses if not x["late_start"])
    made_back = sum(x["recovered_min"] for x in recoveries)
    return {
        "train_id": train_id,
        "headcode": train_id[2:6],
        "operator": operators.get(first["toc_id"]),
        "toc_id": first["toc_id"],
        "day": day.isoformat(),
        "starts_with_departure": first["planned_event_type"] == "DEPARTURE",
        "origin": stops[0],
        "last_report": stops[-1],
        "has_public_times": any(s["public"] for s in stops),
        "breakdown": {
            "start_delay_min": start_delay,
            "lost_min": lost,
            "recovered_min": made_back,
            "small_steps_min": last["delay_min"] - start_delay - lost + made_back,
            "final_delay_min": last["delay_min"],
        },
        "losses": losses,
        "recoveries": recoveries,
        "stops": stops,
    }

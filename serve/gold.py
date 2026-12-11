"""Queries behind the API's gold endpoints (task 12a.4). Definitions: docs/metrics.md.

Every function takes `q(sql, params) -> list[dict]` and returns plain JSON-ready data. Values
reach SQL only as bound parameters. Days are UK local dates, as in gold.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

PUNCTUALITY = "lake.gold.punctuality_hourly"
HOTSPOTS = "lake.gold.delay_hotspots"
REACTIONARY = "lake.gold.reactionary_delay"
EVENTS = "lake.gold.incident_events"
LOCATIONS = "lake.gold.locations"
LONDON = ZoneInfo("Europe/London")


def headcode(train_id: str | None) -> str | None:
    """The public 4-character train code inside a TRUST train_id (e.g. 121Y07M618 -> 1Y07)."""
    return train_id[2:6] if train_id and len(train_id) >= 6 else train_id


def pct(part, whole) -> float | None:
    return round(100.0 * part / whole, 1) if whole else None


def days(q) -> dict:
    row = q(f"SELECT min(local_date) AS first_day, max(local_date) AS last_day FROM {PUNCTUALITY}")[
        0
    ]
    return row


def latest_day(q) -> date:
    return date.fromisoformat(days(q)["last_day"])


def pulse(q, day: date) -> dict:
    """Headline numbers for `day` and the same weekday a week earlier: one grouped query per gold
    table (each Iceberg scan costs a metadata and file round trip; 17 small ones took ~3 s)."""
    week = day - timedelta(days=7)
    days = [day, week]
    punctuality = {
        r["local_date"]: r
        for r in q(
            f"SELECT local_date, sum(arrivals) AS arrivals, sum(on_time_arrivals) AS on_time "
            f"FROM {PUNCTUALITY} WHERE local_date IN (?, ?) GROUP BY local_date",
            days,
        )
    }
    hourly = q(
        f"SELECT local_date, local_hour AS hour, sum(delay_gained_min) AS delay, "
        f"sum(passenger_delay_gained_min) AS pax, sum(coalesce(origin_delay_min, 0)) AS late "
        f"FROM {HOTSPOTS} WHERE local_date IN (?, ?) GROUP BY local_date, local_hour",
        days,
    )
    knock_on = {
        r["local_date"]: r
        for r in q(
            f"SELECT local_date, count(*) AS clusters, sum(reactionary_trains) AS trains, "
            f"sum(reactionary_delay_min) AS minutes FROM {REACTIONARY} "
            "WHERE local_date IN (?, ?) GROUP BY local_date",
            days,
        )
    }

    def totals(d: date) -> dict:
        key = d.isoformat()
        hours = [h for h in hourly if h["local_date"] == key]
        p = punctuality.get(key, {})
        k = knock_on.get(key, {})
        return {
            "arrivals": p.get("arrivals") or 0,
            "on_time": p.get("on_time") or 0,
            "delay": sum(h["delay"] or 0 for h in hours),
            "pax": sum(h["pax"] or 0 for h in hours),
            "late": sum(h["late"] or 0 for h in hours),
            "clusters": k.get("clusters") or 0,
            "ko_trains": k.get("trains") or 0,
            "ko_min": k.get("minutes") or 0,
            "by_hour": {h["hour"]: h for h in hours},
        }

    now, before = totals(day), totals(week)
    return {
        "day": day.isoformat(),
        "on_time_pct": pct(now["on_time"], now["arrivals"]),
        "arrivals": now["arrivals"],
        "on_time_arrivals": now["on_time"],
        "delay_created_min": now["delay"],
        "passenger_delay_created_min": now["pax"],
        "late_start_min": now["late"],
        "late_start_share_pct": pct(now["late"], now["delay"]),
        "knock_on": {
            "clusters": now["clusters"],
            "trains": now["ko_trains"],
            "minutes": now["ko_min"],
        },
        "hourly": [
            {
                "hour": h,
                "delay_min": (now["by_hour"].get(h) or {}).get("delay") or 0,
                "passenger_delay_min": (now["by_hour"].get(h) or {}).get("pax") or 0,
            }
            for h in range(24)
        ],
        "same_weekday_last_week": {
            "day": week.isoformat(),
            "on_time_pct": pct(before["on_time"], before["arrivals"]),
            "delay_created_min": before["delay"],
        },
    }


def hotspots(q, day: date, hour: int | None, limit: int) -> list[dict]:
    hour_filter = "AND h.local_hour = ?" if hour is not None else ""
    params = [day] + ([hour] if hour is not None else []) + [limit]
    rows = q(
        f"""
        SELECT h.loc_stanox AS stanox, any_value(h.location_name) AS name, any_value(h.crs) AS crs,
               sum(h.delay_gained_min) AS delay_min,
               sum(h.passenger_delay_gained_min) AS passenger_delay_min,
               sum(coalesce(h.origin_delay_min, 0)) AS late_start_min,
               -- summed per hour: a train counts twice only if it lost time here in two hours
               sum(h.trains_gaining_delay) AS trains,
               any_value(l.latitude) AS latitude, any_value(l.longitude) AS longitude
        FROM {HOTSPOTS} AS h LEFT JOIN {LOCATIONS} AS l ON l.stanox = h.loc_stanox
        WHERE h.local_date = ? {hour_filter}
        GROUP BY h.loc_stanox
        HAVING sum(h.delay_gained_min) > 0
        ORDER BY delay_min DESC, stanox
        LIMIT ?
        """,
        params,
    )
    for rank, r in enumerate(rows, start=1):
        r["rank"] = rank
        r["on_map"] = r["latitude"] is not None
    return rows


def incidents(q, day: date, limit: int, stanox: str | None = None) -> list[dict]:
    where = "r.local_date = ?" + (" AND r.loc_stanox = ?" if stanox else "")
    params = [day] + ([stanox] if stanox else []) + [limit]
    rows = q(
        f"""
        SELECT r.loc_stanox AS stanox, r.location_name AS name, r.crs,
               r.cluster_start, r.cluster_end, r.primary_train_id, r.primary_delay_min,
               r.reactionary_trains, r.reactionary_delay_min, r.passenger_reactionary_delay_min,
               r.delay_events, l.latitude, l.longitude
        FROM {REACTIONARY} AS r LEFT JOIN {LOCATIONS} AS l ON l.stanox = r.loc_stanox
        WHERE {where}
        ORDER BY r.reactionary_delay_min DESC, r.cluster_start
        LIMIT ?
        """,
        params,
    )
    for r in rows:
        r["primary_headcode"] = headcode(r.pop("primary_train_id"))
        r["on_map"] = r["latitude"] is not None
    return rows


def coordinates(q) -> dict[str, tuple[float, float]]:
    """STANOX -> (latitude, longitude) for every place with public coordinates (~2,600): small
    enough to keep in memory, so incident requests need no join."""
    rows = q(f"SELECT stanox, latitude, longitude FROM {LOCATIONS} WHERE latitude IS NOT NULL")
    return {r["stanox"]: (r["latitude"], r["longitude"]) for r in rows}


def operator_names(q) -> dict[str, str]:
    rows = q(f"SELECT toc_id, any_value(operator_name) AS name FROM {PUNCTUALITY} GROUP BY toc_id")
    return {r["toc_id"]: r["name"] for r in rows}


def _place(stanox: str | None, places: dict) -> dict:
    lat, lon = places.get(stanox, (None, None))
    return {"latitude": lat, "longitude": lon, "on_map": lat is not None}


def incident(q, stanox: str, start: datetime, places: dict, operators: dict) -> dict | None:
    """One incident cluster replayed event by event, and where each delayed train went: its
    latest report (destination once arrived) and the incidents it came from and went on to
    (the same train in another cluster within a day either side). docs/metrics.md §6b.

    ONE Iceberg query (each scan of a gold table costs ~0.3-2 s): the cluster's events and the
    same trains' events elsewhere. The summary is computed from the events, which add up to the
    gold.reactionary_delay row by construction (dbt test assert_incident_events_reconcile)."""
    day = start.astimezone(LONDON).date()
    rows = q(
        f"""
        WITH here AS (
            SELECT train_id FROM {EVENTS}
            WHERE local_date = ? AND loc_stanox = ? AND cluster_start = ?
        )
        SELECT loc_stanox, location_name, crs, cluster_start, event_seq, train_id, headcode,
               toc_id, is_passenger, is_primary_train, event_ts, gain_min, delay_min,
               last_stanox, last_location_name, last_crs, last_ts, last_delay_min,
               last_delay_gbtt_min, later_gain_min, later_recovered_min,
               loc_stanox = ? AND cluster_start = ? AS is_here
        FROM {EVENTS}
        WHERE local_date BETWEEN ? AND ? AND train_id IN (SELECT train_id FROM here)
        ORDER BY event_ts, event_seq
        """,
        [day, stanox, start, stanox, start, day - timedelta(days=1), day + timedelta(days=1)],
    )
    here = sorted((r for r in rows if r["is_here"]), key=lambda r: r["event_seq"])
    if not here:
        return None
    by_train: dict[str, list[dict]] = {}
    for r in rows:
        if not r["is_here"]:
            by_train.setdefault(r["train_id"], []).append(
                {
                    "stanox": r["loc_stanox"],
                    "name": r["location_name"],
                    "crs": r["crs"],
                    "cluster_start": r["cluster_start"],
                    "time": r["event_ts"],
                    "gain_min": r["gain_min"],
                    **_place(r["loc_stanox"], places),
                }
            )
    events = []
    for r in here:
        elsewhere = by_train.get(r["train_id"], [])
        events.append(
            {
                "seq": r["event_seq"],
                "train_id": r["train_id"],
                "headcode": r["headcode"],
                "toc_id": r["toc_id"],
                "operator": operators.get(r["toc_id"]),
                "is_passenger": r["is_passenger"],
                "is_primary_train": r["is_primary_train"],
                "time": r["event_ts"],
                "gain_min": r["gain_min"],
                "delay_min": r["delay_min"],
                "later_gain_min": r["later_gain_min"],
                "later_recovered_min": r["later_recovered_min"],
                "went_to": {
                    "stanox": r["last_stanox"],
                    "name": r["last_location_name"],
                    "crs": r["last_crs"],
                    "time": r["last_ts"],
                    "delay_min": r["last_delay_min"],
                    "public_delay_min": r["last_delay_gbtt_min"],
                    **_place(r["last_stanox"], places),
                },
                "came_from": next(
                    (o for o in reversed(elsewhere) if o["time"] < r["event_ts"]), None
                ),
                "went_on_to": next((o for o in elsewhere if o["time"] > r["event_ts"]), None),
            }
        )
    reactionary = [e for e in events if not e["is_primary_train"]]
    first = here[0]
    # Spread: each train once, at its latest event here (its final state after this incident).
    final = {e["train_id"]: e for e in events}.values()
    return {
        "stanox": first["loc_stanox"],
        "name": first["location_name"],
        "crs": first["crs"],
        "day": day.isoformat(),
        "cluster_start": first["cluster_start"],
        "cluster_end": max(e["time"] for e in events),
        "primary_headcode": events[0]["headcode"],
        "primary_delay_min": events[0]["gain_min"],
        "reactionary_trains": len({e["train_id"] for e in reactionary}),
        "reactionary_delay_min": sum(e["gain_min"] for e in reactionary),
        "passenger_reactionary_delay_min": sum(
            e["gain_min"] for e in reactionary if e["is_passenger"]
        ),
        "delay_events": len(events),
        **_place(first["loc_stanox"], places),
        "spread": {
            "trains": len(final),
            "places_reached": len({e["went_to"]["stanox"] for e in final}),
            "late_at_last_report": sum(1 for e in final if (e["went_to"]["delay_min"] or 0) >= 3),
            "minutes_late_at_last_report": sum(
                max(e["went_to"]["delay_min"] or 0, 0) for e in final
            ),
            "trains_in_later_incidents": sum(1 for e in final if e["went_on_to"]),
        },
        "events": events,
    }


def operator_rankings(q, day: date, period_days: int, min_arrivals: int) -> list[dict]:
    first = day - timedelta(days=period_days - 1)
    rows = q(
        f"""
        SELECT toc_id, any_value(operator_name) AS operator,
               any_value(service_group) AS service_group,
               local_date, sum(arrivals) AS arrivals, sum(on_time_arrivals) AS on_time
        FROM {PUNCTUALITY} WHERE local_date BETWEEN ? AND ?
        GROUP BY toc_id, local_date ORDER BY toc_id, local_date
        """,
        [first, day],
    )
    operators: dict[str, dict] = {}
    for r in rows:
        op = operators.setdefault(
            r["toc_id"],
            {"toc_id": r["toc_id"], "operator": r["operator"], "service_group": r["service_group"],
             "daily": [], "_a": 0, "_ot": 0},
        )  # fmt: skip
        op["daily"].append(
            {"day": r["local_date"], "on_time_pct": pct(r["on_time"], r["arrivals"])}
        )
        op["_a"] += r["arrivals"]
        op["_ot"] += r["on_time"]
        if r["local_date"] == day.isoformat():
            op["arrivals"], op["on_time_pct"] = r["arrivals"], pct(r["on_time"], r["arrivals"])
    ranked = []
    for op in operators.values():
        # Not running on `day` (only earlier in the trend): not ranked, whatever min_arrivals.
        if "arrivals" not in op or op["arrivals"] < min_arrivals:
            continue
        op["period_on_time_pct"] = pct(op.pop("_ot"), op.pop("_a"))
        ranked.append(op)
    ranked.sort(key=lambda o: (-(o["on_time_pct"] or 0), o["operator"]))
    for rank, op in enumerate(ranked, start=1):
        op["rank"] = rank
    return ranked


def find_location(q, code: str) -> dict | None:
    """A STANOX (5 digits) or a CRS code (3 letters)."""
    column = "stanox" if code.isdigit() else "crs"
    rows = q(
        f"SELECT stanox, location_name AS name, crs, latitude, longitude FROM {LOCATIONS} "
        f"WHERE {column} = ? ORDER BY stanox LIMIT 1",
        [code.upper()],
    )
    return rows[0] if rows else None


def station(q, location: dict, day: date) -> dict:
    stanox = location["stanox"]
    hours = q(
        f"SELECT local_hour AS hour, sum(delay_gained_min) AS delay_min, "
        f"sum(trains_gaining_delay) AS trains, "
        f"sum(coalesce(origin_delay_min, 0)) AS late_start_min FROM {HOTSPOTS} "
        "WHERE local_date = ? AND loc_stanox = ? GROUP BY local_hour ORDER BY local_hour",
        [day, stanox],
    )
    total = sum(h["delay_min"] for h in hours)
    late = sum(h["late_start_min"] for h in hours)
    rank_rows = q(
        f"SELECT count(*) + 1 AS rank FROM (SELECT loc_stanox, sum(delay_gained_min) AS d "
        f"FROM {HOTSPOTS} WHERE local_date = ? GROUP BY loc_stanox) WHERE d > ?",
        [day, total],
    )
    return {
        **location,
        "day": day.isoformat(),
        "delay_created_min": total,
        "trains_delayed": sum(h["trains"] for h in hours),
        "late_start_min": late,
        "late_start_share_pct": pct(late, total),
        "rank": rank_rows[0]["rank"] if total else None,
        "hourly": hours,
        "incidents": incidents(q, day, 5, stanox),
    }

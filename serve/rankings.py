"""Rankings (task 12c.2): operators and stations by on-time %, places by delay created, each with
a 28-day trend and its movement against the previous period of the same length.

One gold query per request, aggregated in DuckDB: per key, the totals of the period and of the
one before, and the 28-day trend as lists. Python only ranks (~4,000 places). Returning one row
per key and day instead took 2-3.5 s for places: 80,000 rows turned into Python objects (F48).
Definitions: docs/metrics.md §4 (punctuality at the destination) and §5 (delay created).
"""

from __future__ import annotations

from datetime import date, timedelta

from serve.gold import HOTSPOTS, PUNCTUALITY, pct

TREND_DAYS = 28
PERIODS = (1, 7, 14)  # two periods always fit inside the 28-day trend

# Fewest arrivals per day of the period for a place or operator to be ranked: below this a
# handful of trains decides the percentage (a station with 3 arrivals would rank first or last).
MIN_ARRIVALS_PER_DAY = {"operators": 50, "stations": 10}

# Sums cast to BIGINT: DuckDB sums integers as HUGEINT/DECIMAL(38,0), which reach Python as
# Decimal objects, about 40 % slower to fetch for 80,000 rows (F48).
SQL = {
    "operators": f"""
        SELECT toc_id AS key, any_value(operator_name) AS name, any_value(service_group) AS grp,
               NULL AS crs, local_date, sum(arrivals)::BIGINT AS arrivals,
               sum(on_time_arrivals)::BIGINT AS on_time, sum(sum_delay_min)::BIGINT AS delay
        FROM {PUNCTUALITY} WHERE local_date BETWEEN ? AND ?
        GROUP BY toc_id, local_date""",
    "stations": f"""
        SELECT destination_stanox AS key, any_value(destination_name) AS name, NULL AS grp,
               any_value(destination_crs) AS crs, local_date, sum(arrivals)::BIGINT AS arrivals,
               sum(on_time_arrivals)::BIGINT AS on_time, sum(sum_delay_min)::BIGINT AS delay
        FROM {PUNCTUALITY} WHERE local_date BETWEEN ? AND ?
        GROUP BY destination_stanox, local_date""",
    "delay": f"""
        SELECT loc_stanox AS key, any_value(location_name) AS name, NULL AS grp,
               any_value(crs) AS crs, local_date, sum(delay_gained_min)::BIGINT AS delay,
               sum(passenger_delay_gained_min)::BIGINT AS passenger_delay,
               sum(coalesce(origin_delay_min, 0))::BIGINT AS late_start
        FROM {HOTSPOTS} WHERE local_date BETWEEN ? AND ?
        GROUP BY loc_stanox, local_date""",
}


def _span(day: date, n: int, back: int = 0) -> tuple[date, date]:
    last = day - timedelta(days=back)
    return last - timedelta(days=n - 1), last


# The daily fields each kind sums: the period totals and the trend are built from these.
FIELDS = {
    "operators": ("arrivals", "on_time", "delay"),
    "stations": ("arrivals", "on_time", "delay"),
    "delay": ("delay", "passenger_delay", "late_start"),
}


def keyed_sql(kind: str) -> str:
    """One row per key: name, period totals (now_*, before_*), and the trend as day offsets
    from the first trend day with that day's values. Parameters: $1 trend start, $2 day,
    $3/$4 current period, $5/$6 previous period."""
    totals = ", ".join(
        f"sum({f}) FILTER (WHERE local_date BETWEEN ${a} AND ${b}) AS {when}_{f}"
        for when, a, b in (("now", 3, 4), ("before", 5, 6))
        for f in FIELDS[kind]
    )
    trend = ", ".join(f"list({f} ORDER BY local_date) AS trend_{f}" for f in FIELDS[kind])
    daily = SQL[kind].replace("BETWEEN ? AND ?", "BETWEEN $1 AND $2")
    return f"""
        WITH daily AS ({daily})
        SELECT key, arg_max(name, local_date) AS name, arg_max(grp, local_date) AS grp,
               arg_max(crs, local_date) AS crs,
               {totals},
               list(date_diff('day', $1::DATE, local_date) ORDER BY local_date) AS trend_day,
               {trend}
        FROM daily GROUP BY key"""


def _summarise(kind: str, totals: dict, n: int) -> dict | None:
    """The period's numbers for one key, or None if it is not ranked in that period."""
    if kind == "delay":
        delay = totals["delay"] or 0
        if delay <= 0:
            return None
        return {
            "value": delay,
            "passenger_delay_min": totals["passenger_delay"] or 0,
            "late_start_share_pct": pct(totals["late_start"] or 0, delay),
        }
    arrivals = totals["arrivals"] or 0
    if arrivals < MIN_ARRIVALS_PER_DAY[kind] * n:
        return None
    return {
        "value": pct(totals["on_time"] or 0, arrivals),
        "arrivals": arrivals,
        "avg_delay_min": round((totals["delay"] or 0) / arrivals, 1),
    }


def _series(kind: str, row: dict) -> list:
    """28 values, one per trend day: delay created (0 on a day without any) or on-time %."""
    if kind == "delay":
        series = [0] * TREND_DAYS
        for i, v in zip(row["trend_day"], row["trend_delay"], strict=True):
            series[i] = v
        return series
    series = [None] * TREND_DAYS
    for i, on_time, arrivals in zip(
        row["trend_day"], row["trend_on_time"], row["trend_arrivals"], strict=True
    ):
        series[i] = pct(on_time, arrivals)
    return series


def _ranks(summaries: dict[str, dict], names: dict[str, str]) -> dict[str, int]:
    """Rank 1 = best on-time % (operators, stations) or most delay created (places). Ties:
    more arrivals first, then name, so the order is stable."""
    order = sorted(
        summaries,
        key=lambda k: (-summaries[k]["value"], -summaries[k].get("arrivals", 0), names[k] or ""),
    )
    return {k: i for i, k in enumerate(order, start=1)}


def rankings(q, kind: str, day: date, period_days: int) -> dict:
    trend = [day - timedelta(days=TREND_DAYS - 1 - i) for i in range(TREND_DAYS)]
    current, previous = _span(day, period_days), _span(day, period_days, back=period_days)
    rows = {r["key"]: r for r in q(keyed_sql(kind), [trend[0], day, *current, *previous])}

    def totals(row: dict, when: str) -> dict:
        return {f: row[f"{when}_{f}"] for f in FIELDS[kind]}

    now = {k: s for k, r in rows.items() if (s := _summarise(kind, totals(r, "now"), period_days))}
    before = {
        k: s for k, r in rows.items() if (s := _summarise(kind, totals(r, "before"), period_days))
    }
    names = {k: r["name"] for k, r in rows.items()}
    rank_now, rank_before = _ranks(now, names), _ranks(before, names)

    out = []
    for key, summary in now.items():
        row = rows[key]
        previous_rank = rank_before.get(key)
        out.append(
            {
                "key": key,
                "name": row["name"],
                "crs": row["crs"],
                "group": row["grp"],
                "rank": rank_now[key],
                "previous_rank": previous_rank,
                # Positive = moved up the table (towards rank 1).
                "movement": None if previous_rank is None else previous_rank - rank_now[key],
                "previous_value": before[key]["value"] if key in before else None,
                **summary,
                "trend": _series(kind, row),
            }
        )
    out.sort(key=lambda r: r["rank"])
    return {
        "kind": kind,
        "day": day.isoformat(),
        "period_days": period_days,
        "period": [current[0].isoformat(), current[1].isoformat()],
        "previous_period": [previous[0].isoformat(), previous[1].isoformat()],
        "min_arrivals": None if kind == "delay" else MIN_ARRIVALS_PER_DAY[kind] * period_days,
        "trend_days": [d.isoformat() for d in trend],
        "rows": out,
    }


def view(full: dict, order: str, search: str | None, limit: int) -> dict:
    """The slice a page shows: ranks come from the full table (cached once per day, kind and
    period), so filtering and ordering never change a rank. 4,078 places with trends were
    1.1 MB; a page shows 50."""
    rows = full["rows"]
    if search:
        s = search.strip().lower()
        rows = [r for r in rows if s in (r["name"] or "").lower() or s == (r["crs"] or "").lower()]
    if order == "worst":
        rows = rows[::-1]
    return {**full, "total": len(full["rows"]), "matched": len(rows), "rows": rows[:limit]}

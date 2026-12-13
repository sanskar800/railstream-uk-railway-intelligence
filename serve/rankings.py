"""Rankings (task 12c.2): operators and stations by on-time %, places by delay created, each with
a 28-day trend and its movement against the previous period of the same length.

One gold query per request: 28 days grouped by key and day; periods and ranks are computed here.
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


def _total(daily: dict, span: tuple[date, date], field: str) -> int:
    first, last = span
    return sum(r[field] or 0 for d, r in daily.items() if first <= d <= last)


def _summarise(kind: str, daily: dict, span: tuple[date, date], n: int) -> dict | None:
    """The period's numbers for one key, or None if it is not ranked in that period."""
    if kind == "delay":
        delay = _total(daily, span, "delay")
        if delay <= 0:
            return None
        late = _total(daily, span, "late_start")
        return {
            "value": delay,
            "passenger_delay_min": _total(daily, span, "passenger_delay"),
            "late_start_share_pct": pct(late, delay),
        }
    arrivals = _total(daily, span, "arrivals")
    if arrivals < MIN_ARRIVALS_PER_DAY[kind] * n:
        return None
    return {
        "value": pct(_total(daily, span, "on_time"), arrivals),
        "arrivals": arrivals,
        "avg_delay_min": round(_total(daily, span, "delay") / arrivals, 1),
    }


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
    rows = q(SQL[kind], [trend[0], day])
    by_key: dict[str, dict[date, dict]] = {}
    info: dict[str, dict] = {}
    for r in rows:
        by_key.setdefault(r["key"], {})[date.fromisoformat(r["local_date"])] = r
        info[r["key"]] = {"name": r["name"], "crs": r["crs"], "group": r["grp"]}

    current, previous = _span(day, period_days), _span(day, period_days, back=period_days)
    now = {k: s for k, d in by_key.items() if (s := _summarise(kind, d, current, period_days))}
    before = {k: s for k, d in by_key.items() if (s := _summarise(kind, d, previous, period_days))}
    names = {k: info[k]["name"] for k in by_key}
    rank_now, rank_before = _ranks(now, names), _ranks(before, names)

    out = []
    for key, summary in now.items():
        daily = by_key[key]
        if kind == "delay":
            series = [daily[d]["delay"] if d in daily else 0 for d in trend]
        else:
            series = [
                pct(daily[d]["on_time"], daily[d]["arrivals"]) if d in daily else None
                for d in trend
            ]
        previous_rank = rank_before.get(key)
        out.append(
            {
                "key": key,
                **info[key],
                "rank": rank_now[key],
                "previous_rank": previous_rank,
                # Positive = moved up the table (towards rank 1).
                "movement": None if previous_rank is None else previous_rank - rank_now[key],
                "previous_value": before[key]["value"] if key in before else None,
                **summary,
                "trend": series,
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

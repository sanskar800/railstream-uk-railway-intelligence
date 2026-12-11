"""Check the live API against the golden values for 2026-11-18 (run on the processing VM).

    python3 scripts/check_api_golden.py [base_url]

18 Nov was recomputed independently in Spark (findings F34) and its gold aggregates are committed
in transform/seeds/golden_2026_11_18.csv; the API must return exactly those numbers. Exit 1 on any
difference.
"""

from __future__ import annotations

import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BASE = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8090/api"
DAY = "2026-11-18"


def get(path: str):
    started = time.monotonic()
    with urllib.request.urlopen(BASE + path, timeout=120) as response:
        body = json.load(response)
    return body, round(time.monotonic() - started, 2)


def main() -> None:
    golden = {}
    seed = ROOT / "transform" / "seeds" / "golden_2026_11_18.csv"
    for line in seed.read_text(encoding="utf-8").splitlines()[1:]:
        metric, key, value = line.split(",")
        golden[(metric, key)] = int(value)

    def total(metric):
        return sum(v for (m, _), v in golden.items() if m == metric)

    pulse, seconds = get(f"/pulse?day={DAY}")
    checks = [
        ("delay created", pulse["delay_created_min"], golden[("hotspots_delay_gained", "all")]),
        (
            "passenger delay",
            pulse["passenger_delay_created_min"],
            golden[("hotspots_passenger_delay_gained", "all")],
        ),
        ("late starts", pulse["late_start_min"], golden[("hotspots_origin_delay", "all")]),
        (
            "knock-on clusters",
            pulse["knock_on"]["clusters"],
            golden[("reactionary_clusters", "all")],
        ),
        ("knock-on trains", pulse["knock_on"]["trains"], golden[("reactionary_trains", "all")]),
        ("knock-on minutes", pulse["knock_on"]["minutes"], golden[("reactionary_delay", "all")]),
        ("arrivals", pulse["arrivals"], total("punctuality_arrivals")),
        ("on-time arrivals", pulse["on_time_arrivals"], total("punctuality_on_time")),
    ]
    ranked, _ = get(f"/rankings/operators?day={DAY}&min_arrivals=0")
    for op in ranked:
        checks.append(
            (
                f"arrivals {op['toc_id']}",
                op["arrivals"],
                golden[("punctuality_arrivals", op["toc_id"])],
            )
        )
    failed = [c for c in checks if c[1] != c[2]]
    print(f"pulse {seconds}s: on time {pulse['on_time_pct']}%; {len(checks)} values checked")
    for name, api, gold in failed:
        print(f"  DIFF {name}: api {api}, golden {gold}")
    _, cached = get(f"/pulse?day={DAY}")
    print(f"pulse again (cache) {cached}s")

    hotspots, seconds = get(f"/hotspots?day={DAY}&limit=5")
    print(f"hotspots {seconds}s:", [(h["name"], h["delay_min"], h["on_map"]) for h in hotspots])
    incidents, seconds = get(f"/incidents?day={DAY}&limit=3")
    print(
        f"incidents {seconds}s:",
        [(i["name"], i["primary_headcode"], i["reactionary_trains"], i["reactionary_delay_min"])
         for i in incidents],
    )  # fmt: skip
    station, seconds = get(f"/stations/BHM?day={DAY}")
    print(
        f"station BHM {seconds}s: {station['delay_created_min']} min, rank {station['rank']}, "
        f"late starts {station['late_start_share_pct']}%, {len(station['incidents'])} incidents"
    )
    print("days:", get("/days")[0])

    # The golden journey (findings F33): 1Y07 lost 18 min at Alnmouth in the incident 1A00 began
    # at 06:33, made back 3 at Newcastle, lost 3 at York in 1V48's incident from 07:40, and
    # reached King's Cross at 10:29 against the public 10:03.
    trains, seconds = get(f"/journeys?headcode=1Y07&day={DAY}")
    print(f"journeys 1Y07 {seconds}s: {[t['train_id'] for t in trains]}")
    j, seconds = get(f"/journeys/121Y07M618?day={DAY}")
    losses = [
        (x["name"], x["gain_min"], (x["incident"] or {}).get("primary_headcode"),
         (x["incident"] or {}).get("cluster_start", "")[11:16])
        for x in j["losses"]
    ]  # fmt: skip
    expected = [("ALNMOUTH", 18, "1A00", "06:33"), ("YORK", 3, "1V48", "07:40")]
    journey_checks = [
        ("journey losses", losses, expected),
        ("journey recoveries", [(r["name"], r["recovered_min"]) for r in j["recoveries"]],
         [("NEWCASTLE", 3)]),
        ("arrival", j["last_report"]["actual"][11:16], "10:29"),
        ("public delay at King's Cross", j["last_report"]["public_delay_min"], 26),
    ]  # fmt: skip
    print(
        f"journey 121Y07M618 {seconds}s: {losses}, "
        f"public delay {j['last_report']['public_delay_min']}"
    )
    for name, api, gold in journey_checks:
        if api != gold:
            failed.append((name, api, gold))
            print(f"  DIFF {name}: api {api}, golden {gold}")
    if failed:
        sys.exit(f"{len(failed)} values differ from the golden day")
    print("all values equal the golden day")


if __name__ == "__main__":
    main()

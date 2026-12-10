"""Build the station coordinates seed from NaPTAN: `make naptan-seed` (task 12a.3).

CORPUS has no coordinates. NaPTAN (Department for Transport, Open Government Licence v3.0) lists
every GB rail station with its latitude and longitude; a rail entry's ATCO code is "9100" + the
station's TIPLOC, which CORPUS also carries, so the join is an exact code match.

Downloads the national-rail area (ATCO area 910) and writes transform/seeds/naptan_rail_stations.csv
with only what the map needs. Run again to refresh; review the diff before committing.
"""

from __future__ import annotations

import csv
import io
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
URL = "https://naptan.api.dft.gov.uk/v1/access-nodes?atcoAreaCodes=910&dataFormat=csv"
OUT = ROOT / "transform" / "seeds" / "naptan_rail_stations.csv"
PREFIX = "9100"


def rows_from(csv_text: str) -> list[dict]:
    """One row per rail TIPLOC; an active entry wins over an inactive one."""
    best: dict[str, dict] = {}
    for r in csv.DictReader(io.StringIO(csv_text)):
        if r["StopType"] != "RLY" or not r["ATCOCode"].startswith(PREFIX):
            continue
        if not r["Latitude"] or not r["Longitude"]:
            continue
        row = {
            "tiploc": r["ATCOCode"][len(PREFIX) :],
            "station_name": r["CommonName"].strip(),
            "latitude": round(float(r["Latitude"]), 6),
            "longitude": round(float(r["Longitude"]), 6),
            "status": r["Status"].strip() or "active",
        }
        current = best.get(row["tiploc"])
        if current is None or (current["status"] != "active" and row["status"] == "active"):
            best[row["tiploc"]] = row
    return sorted(best.values(), key=lambda r: r["tiploc"])


def main() -> None:
    source = sys.argv[1] if len(sys.argv) > 1 else None
    if source:
        text = Path(source).read_text(encoding="utf-8")
    else:
        with urllib.request.urlopen(URL, timeout=60) as response:
            text = response.read().decode("utf-8")
    rows = rows_from(text)
    with OUT.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    active = sum(r["status"] == "active" for r in rows)
    print(f"wrote {len(rows)} stations ({active} active) to {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()

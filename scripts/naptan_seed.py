"""Build the station coordinates seed from NaPTAN: `make naptan-seed` (task 12a.3).

CORPUS has no coordinates. NaPTAN (Department for Transport, Open Government Licence v3.0) lists
every GB rail station with its latitude and longitude; a rail entry's ATCO code is "9100" + the
station's TIPLOC, which CORPUS also carries, so the join is an exact code match.

A STANOX has many TIPLOCs (Victoria has 18: station, platforms, sidings) and NaPTAN may use a
different one from the TIPLOC our reference keeps (VICTRIC vs VICTRIA), so each NaPTAN station
is mapped to its STANOX through every TIPLOC in the CORPUS extract
(data/reference/CORPUSExtract.json.gz).
A first version joined on the one kept TIPLOC and left Waterloo, Victoria and London Bridge off
the map (findings F39).

Downloads the national-rail area (ATCO area 910) and writes
transform/seeds/naptan_rail_stations.csv, one row per STANOX. Run again to refresh (and after a CORPUS refresh); review the diff.
"""

from __future__ import annotations

import csv
import gzip
import io
import json
import sys
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
URL = "https://naptan.api.dft.gov.uk/v1/access-nodes?atcoAreaCodes=910&dataFormat=csv"
OUT = ROOT / "transform" / "seeds" / "naptan_rail_stations.csv"
PREFIX = "9100"
CORPUS = ROOT / "data" / "reference" / "CORPUSExtract.json.gz"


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


def tiploc_to_stanox(corpus_path: Path = CORPUS) -> dict[str, str]:
    with gzip.open(corpus_path, "rt", encoding="utf-8") as fh:
        records = json.load(fh)["TIPLOCDATA"]
    mapping = {}
    for r in records:
        tiploc, stanox = str(r.get("TIPLOC") or "").strip(), str(r.get("STANOX") or "").strip()
        if tiploc and stanox:
            mapping[tiploc] = stanox
    return mapping


def by_stanox(stations: list[dict], mapping: dict[str, str]) -> tuple[list[dict], int]:
    """One row per STANOX: active stations first, then by TIPLOC (several entries of one
    station, such as Clapham Junction's five, lie within metres of each other)."""
    chosen: dict[str, dict] = {}
    unmatched = 0
    ranked = sorted(stations, key=lambda s: (s["status"] != "active", s["tiploc"]))
    for s in ranked:
        stanox = mapping.get(s["tiploc"])
        if stanox is None:
            unmatched += 1
            continue
        chosen.setdefault(stanox, {"stanox": stanox, **s})
    return sorted(chosen.values(), key=lambda r: r["stanox"]), unmatched


def main() -> None:
    source = sys.argv[1] if len(sys.argv) > 1 else None
    if source:
        text = Path(source).read_text(encoding="utf-8")
    else:
        with urllib.request.urlopen(URL, timeout=60) as response:
            text = response.read().decode("utf-8")
    rows, unmatched = by_stanox(rows_from(text), tiploc_to_stanox())
    with OUT.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    active = sum(r["status"] == "active" for r in rows)
    print(f"wrote {len(rows)} STANOX ({active} active); {unmatched} NaPTAN TIPLOCs not in CORPUS")


if __name__ == "__main__":
    main()

"""Copy the captured days the benchmark replays from the capture VM to the processing VM.

The processing VM keeps no raw archive (ADR-012), so the benchmark's few days (about 37 MB a
day, compressed) are copied into its data/bench/raw, through this laptop (scp -3: the VMs do
not hold each other's keys). Safe to rerun: complete days are skipped.

    uv run python scripts/bench_fetch.py     (make bench-fetch; CAPTURE_HOST and CORE_HOST in .env)
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from bench.scenarios import PLAN, REHEARSAL, days_needed  # noqa: E402

SOURCE = "railstream/data/raw/trust"
TARGET = "railstream/data/bench/raw"


def main() -> None:
    env = {**dotenv_values(ROOT / ".env"), **os.environ}
    capture, core = env.get("CAPTURE_HOST"), env.get("CORE_HOST")
    if not capture or not core:
        sys.exit("Set CAPTURE_HOST and CORE_HOST (ubuntu@<ip>) in .env")
    key = str(
        Path(env.get("CAPTURE_SSH_KEY", Path.home() / ".ssh" / "railstream_oci")).expanduser()
    )
    ssh = ["ssh", "-i", key, "-o", "BatchMode=yes"]
    for day in days_needed(PLAN + REHEARSAL):
        have = subprocess.run(
            [*ssh, core, f"ls {TARGET}/date={day} 2>/dev/null | grep -c 'hour=.*gz'"],
            capture_output=True, text=True,
        ).stdout.strip()  # fmt: skip
        if have == "24":
            print(f"{day}: already there")
            continue
        subprocess.run([*ssh, core, f"mkdir -p {TARGET}"], check=True)
        source, target = f"{capture}:{SOURCE}/date={day}", f"{core}:{TARGET}/"
        subprocess.run(["scp", "-3", "-q", "-r", "-i", key, source, target], check=True)
        print(f"{day}: copied")


if __name__ == "__main__":
    main()

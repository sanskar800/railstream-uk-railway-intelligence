# Development and operations guide

How to set up, deploy, run and recover RailStream. Design: [architecture.md](architecture.md); decisions: [adr/](adr/README.md); what the build revealed: [findings.md](findings.md).

## 1. Tools (laptop)

| Tool | Why | Check |
|---|---|---|
| uv | Python version, virtual environment and lock file in one tool; identical installs everywhere (Python 3.12, `.python-version`) | `uv --version`; `make setup` creates `.venv` |
| Docker + Compose | Every service runs in a container; the laptop runs the same stack for integration tests | `docker info`, `docker compose version` |
| GNU make | One documented entry point per task; `make help` lists them | `make --version` |
| Node 22 | Only to work on the web app (`web/`); the API image builds it itself | `node --version` |

No Java is needed: Spark runs in its own image. Credentials live only in `.env` (copy `.env.example`; `.env` is git-ignored).

## 2. Accounts

- **Network Rail open data feeds** (free, https://publicdatafeeds.networkrail.co.uk): the live TRUST movement feed (STOMP, `TRAIN_MVT_ALL_TOC`) and the CORPUS location file. `NR_USERNAME` / `NR_PASSWORD` in `.env`.
- **Rail Data Marketplace** (free, https://raildata.org.uk): only for the one-off comparison with official delay attribution (`make attribution-check`, findings F31/F33). Files are downloaded by hand into `data/reference/delay_attribution/`; no credentials in `.env`.
- **Oracle Cloud** (Always Free only, ADR-012) and **DuckDNS** (free name for the public site, ADR-021).

## 3. Deployment

Two Always Free VMs; the laptop is for code only.

| | Capture VM | Processing VM |
|---|---|---|
| Shape | E2.1.Micro, 1 GB, x86 | A1.Flex, 2 OCPU / 12 GB, ARM, 150 GB disk |
| Runs | The STOMP bridge (container, 256 MB) and the hourly archive backup timer | The whole Compose stack: Redpanda, SeaweedFS, Postgres, Lakekeeper, Spark bronze/silver, Spark Connect, Airflow, API, Caddy |
| `.env` key on the laptop | `CAPTURE_HOST` | `CORE_HOST` |
| One-off setup | `infra/capture/setup-vm.sh`, then `infra/capture/install-backup.sh` | `infra/cloud/setup-core.sh`, then `infra/cloud/install-monitoring.sh` |

SSH key `~/.ssh/railstream_oci`. Kafka's private listener (TCP 29092) accepts only the subnet 10.0.0.0/24; from the internet only 80/443 (Caddy) and SSH are open. Never put the project on a paid shape.

**Exactly one bridge may run.** A second bridge on the same durable subscription is not refused: the broker splits the feed between them and each archive silently holds half (F6).

### Deploying a change

Commit and push from the laptop; on the VM `git pull`, then rebuild what changed (images copy code at build time; only `orchestration/dags/` and `transform/` are mounted):

| Changed | Run on the VM |
|---|---|
| `streaming/`, `trust/`, `ingest/`, `contracts/` | `make stream && make silver` (and `make airflow` for Spark Connect) |
| `orchestration/` (incl. a DAG importing a new module), `trust/` | `make airflow` |
| `serve/`, `web/` | `make public` (or `make serve`) |
| capture bridge | on the capture VM: `docker compose -f infra/capture/compose.yaml up -d --build` (offline a few seconds; the durable subscription redelivers) |

Then `make verify-deploy`: it compares every Python and JSON file inside each running container with the checkout and fails if any differ (a stale image once ran two-day-old code, F34). New DAGs start paused: `docker exec railstream-airflow-1 airflow dags unpause <dag>`.

Commands run over a non-login SSH session do not load `~/.local/bin`; prefix `export PATH=$HOME/.local/bin:$PATH` before targets that use `uv`.

### Looking at it

- `make tunnel` (laptop): Redpanda Console http://localhost:8085, Spark UI 4040 (bronze) / 4041 (silver), Airflow 8086, Lakekeeper http://localhost:8181/ui, API http://localhost:8090/api/docs.
- `make sql Q="SELECT count(*) FROM silver.trust_movement"`: runs in a short-lived Spark container on the VM (`SQL_ROWS=200` for more rows).
- Public site: https://railstream-gb.duckdns.org (status page at `/status`).

## 4. Running the pipeline

On the processing VM, in order: `make up` (core services, lakehouse init, topics and schemas), `make stream` (bronze), `make airflow`, `make load-corpus` once, `make silver`, `make public`. Every long-running service has `restart: unless-stopped`; `railstream-autoheal.timer` restarts containers Docker reports unhealthy.

### Scheduled jobs (Airflow, UTC)

| DAG | When | What |
|---|---|---|
| `build_gold` | every 15 min (not 03:00-03:59) | Silver freshness check, `dbt build` (light: last 2 hours, heavy models skipped; full on every third hour), then publish the API's serving copy (ADR-018, ADR-020) |
| `iceberg_maintenance` | 03:00 | Gold first: rewrite whole, drop dangling deletes; then compact bronze and silver, expire snapshots, remove orphans; then rebuild the journey copy. Results in `ops.maintenance_runs` |
| `journeys_copy` | 12:45 | Rebuild the journey copy so yesterday is covered |
| `quality_checks` | 04:30 | Ten SQL checks; every result in `ops.quality_checks`; fails if any check fails |
| `refresh_corpus` | Mon, Thu 04:00 | Download, validate and load CORPUS as a new immutable version of `ref.locations` |

Other batch commands: `make dbt ARGS="build --select delay_hotspots"`, `make gold-backfill FROM=YYYY-MM-DD` (7-day chunks, then a full serving copy), `make serving-full`, `make serving-journeys`, `make naptan-seed` (refresh station coordinates; review the diff), `make dbt-docs`.

### API and public site

- `serve/` is a read-only FastAPI app. Gold comes from the local serving copy (`gold-<time>.duckdb` + `CURRENT` pointer in the `gold-serving` volume; Iceberg if absent). Journeys for the last 14 complete days come from `journeys-<time>.duckdb` + `JOURNEYS`; today from Iceberg.
- Storage access uses the SeaweedFS identity `viewer` (read and list only): `VIEWER_S3_ACCESS_KEY` / `VIEWER_S3_SECRET_KEY`. dbt uses the scoped `dbt` identity.
- `make public` starts the API and Caddy: automatic Let's Encrypt certificates for `PUBLIC_HOST`, HSTS and security headers, no access log. Do not delete the `caddy-data` volume (certificate rate limits). The DuckDNS record is set by hand to the VM's public IP.
- Rate limit per client: burst 120, then 2 requests/s (`API_RATE_BURST`, `API_RATE_PER_S`), 429 with `Retry-After`; `/api/health` is exempt.
- Data Explorer (ADR-019): off unless `EXPLORER_PASSWORD` (12+ characters) is set in the VM's `.env`.
- Status page: host facts are written every minute to `data/status/` by `railstream-feed-age.timer` (`ops/status.py`); showing Oracle alarm states needs `Allow dynamic-group railstream-core to read alarms in tenancy` in the policy `railstream-metrics`.
- `python3 scripts/check_api_golden.py` (on the VM): the live API must return the golden day (2026-11-18) exactly.

### Alerts

`feed_age_seconds` and `disk_used_percent` are published to Oracle Monitoring every minute; alarms email `railstream-alerts` when the feed age passes 120 s (fires after about 3-4 minutes of silence, inside the broker's 5-minute hold), when the metric is absent for 5 minutes, or when the disk passes 80 % (ADR-014, F28, F36).

## 5. Recovery

**Capture outages over 5 minutes lose data.** The broker keeps a disconnected durable subscriber's messages for 300 s, and TRUST cannot be replayed. The bridge logs `DATA GAP` for longer outages; a watchdog exits the process after 3 minutes without a frame and Docker restarts it inside the window (F41). Known gaps: 2026-11-26 13:38-13:42 UTC (a deliberate test, F36) and 2026-12-11 05:42-12:52 UTC (F41).

**Storage or Spark outage:** nothing to do while it lasts. Kafka keeps 7 days; the jobs restart and resume from their checkpoints (F25, F36).

**Damaged capture files:** an interrupted last append is cut back to the last complete record (the removed bytes are kept as `.damaged-<id>`); a file with interior corruption is renamed `.corrupt-<id>` and capture continues with a fresh file. Replay refuses windows with missing hours, so the gap stays visible.

**Refilling Kafka from the archive** (after a long processing outage, or on a fresh VM): on the capture VM,

```bash
docker compose -f infra/capture/compose.yaml run --rm --no-deps -e BRIDGE_KAFKA_BOOTSTRAP= stomp-bridge \
  python -m ingest.replay --root /data/raw/trust --from <start> --to <end> --speed 0 --kafka 10.0.0.231:29092
```

Take the window from the data (the last offset and row that landed), not from the first error in a log (F28); end it at the first live message's receive time. Silver dedupes any overlap. Replay exit codes: 0 complete; 1 missing hour, corrupt input, empty window or unconfirmed delivery; 2 bad arguments; 130 interrupted. A failed run may have delivered part of the window; it is not a rollback.

**Checkpoints:** never delete or edit them to make a job green. Restarting with the same checkpoint re-runs an interrupted batch exactly once (F17, F37). If Kafka has expired an unread offset, `failOnDataLoss=true` stops the job: replay the window into a separate topic, table and checkpoint, audit it, then reconcile.

**Archive history:** completed hours are backed up hourly to Object Storage (append-only, ADR-013). Restore an hour with `rclone copyto oci:railstream-raw-archive/trust/date=…/hour=….jsonl.gz <file>` on the capture VM. `make pull-raw` copies completed hours to the laptop.

## 6. Tests and CI

| Command | What | Needs |
|---|---|---|
| `make lint` | ruff check and format check | nothing |
| `make test` | 315 unit tests (pure Python; DuckDB in memory for the SQL) | nothing |
| `cd web && npm test` | 27 web unit tests (vitest) | Node |
| `make it` | 6 integration tests against the local stack: bronze exactly-once and SIGKILL tests, silver corrections and watermark, CORPUS workflow, Iceberg maintenance | `make up`, `make stream`, `make airflow` |
| `make dbt ARGS="build"` | 40 dbt tests incl. the golden day and reconciliation tests | the stack |
| `make schemas` / `scripts/check_contracts.sh` | Contract compatibility (BACKWARD_TRANSITIVE + required-field guard, ADR-006) | Redpanda |

CI (`.github/workflows/ci.yml`) runs lint and unit tests, the web tests and build, and the contract check against an empty Redpanda on every push. Run `make lint` with `set -o pipefail` before committing, and check CI after each push.

Integration tests create their own topics, tables and checkpoints and clean them up in `finally`. Kafka from the laptop is `127.0.0.1:19092`, not `localhost` (Windows tries `::1` first; F12).

## 7. Benchmark

The replay benchmark (`bench/`, definitions in [metrics.md §11](metrics.md#11-replay-benchmark-day-13-bench)) replays captured days into an isolated topic and isolated tables on the processing VM.

1. Laptop: `make bench-fetch` copies the needed archive days to the processing VM.
2. VM: `make bench-rehearsal` runs the procedure on small windows beside the live jobs (~10 min; output in `results/_scratch/`).
3. VM: `make bench` pauses live streaming and gold builds (waiting for an in-flight build), runs the scenarios (~75 min), then resumes live and removes every bench topic, table and checkpoint, even after a failure.
4. Laptop: copy `results/bench/<run>/` back, then `make report` writes [benchmark.md](benchmark.md).

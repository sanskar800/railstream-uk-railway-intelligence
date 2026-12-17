# RailStream

Real-time GB rail performance lakehouse. Every train-movement report from the Network Rail TRUST feed (~850,000 a day) is captured, streamed through Kafka and Spark into Apache Iceberg, modelled with dbt into punctuality, delay-hotspot and knock-on-delay tables, and served as a public web app: **https://railstream-gb.duckdns.org**.

Runs 24/7 on two Oracle Cloud **Always Free** VMs for £0.

> Unofficial, independent project. Not affiliated with or endorsed by Network Rail.

## What it answers

Written for a route control manager ([brief](docs/brief.md)):

- Which locations caused the most **knock-on (reactionary) delay** this morning, and which train started it?
- Where are trains **losing time right now**?
- How **punctual** is each operator today, and when did it go wrong?
- **Why was my train late?** One journey, report by report, with the incidents it ran into.
- **Can I trust what I'm looking at?** Feed age, every layer's freshness, failed checks and gaps on a status page.

## Architecture

```
Network Rail TRUST (STOMP)
  └─► capture VM: durable subscription → raw archive on disk (fsync, then ACK) → hourly backup
        └─► processing VM: Redpanda (Kafka) → Spark bronze → Spark silver → Iceberg (SeaweedFS + Lakekeeper)
              → Airflow: dbt-duckdb gold every 15 min, nightly compaction, quality checks
              → FastAPI + React (DuckDB serving copies) → Caddy HTTPS → public
```

| Layer | Technology | What it guarantees |
|---|---|---|
| Capture | Python STOMP bridge, systemd backup to Object Storage | Nothing acknowledged before it is on disk; the archive is the source of truth and can rebuild everything |
| Stream | Redpanda (Kafka API, JSON Schema registry), Spark Structured Streaming 4.1 | Exactly once per Kafka offset into bronze; silver dedupes redeliveries and applies corrections by planned-call identity |
| Lakehouse | Apache Iceberg 1.12, Lakekeeper REST catalog, SeaweedFS (S3) | Atomic commits, time travel, merge-on-read for silver, nightly compaction |
| Transform | dbt-duckdb into Iceberg, Airflow 3.4 | Rolling 3-day rebuilds, 40 dbt tests including a golden day recomputed independently in Spark |
| Serve | FastAPI, DuckDB, React + Vite, Caddy | Read-only keys, bound SQL parameters, per-client rate limit, HTTPS |
| Operate | Oracle Monitoring alarms, status page, Docker restart policies, watchdogs | Freshness alarm inside the feed's 5-minute redelivery window; self-healing capture |

Details: [architecture](docs/architecture.md) · [21 design decisions](docs/adr/README.md) · [metric definitions](docs/metrics.md) · [data sources](docs/data-sources.md).

## Measured

Every number comes from a real run on the deployed system; the evidence is in [findings](docs/findings.md) (F-numbers) and `results/dev/`.

| Claim | Result | Source |
|---|---|---|
| Archive and bronze agree | Equal on every day, 15,292,596 messages in total; 0 offset holes or duplicates | F34 |
| Crash safety | Bronze and silver SIGKILLed mid-batch three times each: no loss, no duplicates | F17, F37 |
| Gold is correct | An independent Spark recompute of 18 Nov matched dbt exactly; the API returns all 39 golden values | F34, F40 |
| Against official delay attribution (different dates: a pattern check) | Location rank correlation 0.711; knock-on share 52.5 % vs 66.5 % official | F33 |
| Serving copy | Cold gold pages 15-50x faster (hotspots 0.95 s → 0.05 s) | F48 |
| Public site | 0.12-0.19 s through the internet; API 3-11 ms when warm | F49 |
| Disaster recovery | 12 days of archive (9.1 M messages) replayed into a new cloud stack in 10 min | F23 |

### Streaming benchmark

TBD: the replay benchmark (`bench/`, method in [metrics.md §11](docs/metrics.md#11-replay-benchmark-day-13-bench)) measures freshness, lag, drain time and maximum throughput at 1x, 10x and 50x real time. Its report, [docs/benchmark.md](docs/benchmark.md), is generated from `results/bench/*.parquet` by `make report`.

## What went wrong, and what it taught

The [findings log](docs/findings.md) records 51 observations. A few that changed the design:

- **Two bridges on one durable subscription silently split the feed in half** (F6): exactly one bridge may run.
- **The disk filled** with copy-on-write churn from silver's MERGE; merge-on-read and per-table retention fixed it, and the separate capture VM meant nothing was lost (F28).
- **DuckDB's Iceberg DELETE never drops data files**: gold grew to 79 M stored rows for 1.1 M live ones until rebuilds became a rolling window with nightly compaction (F32).
- **The capture bridge hung on a reconnect for 7 hours**; every external call now has a time limit and a watchdog restarts the process inside the 5-minute window (F41).
- **Minute rounding is most of "delay gained"**: counting only steps of 3+ minutes brought the network total from ~3x to within 18 % of the official figure (F33).

## Repository

| Path | Contents |
|---|---|
| `ingest/` | STOMP bridge (capture, Kafka publishing), replay, topics and schema registration |
| `streaming/` | Spark bronze and silver jobs, Spark Connect server, `make sql` |
| `trust/` | TRUST parsing, contracts, timestamps (the BST trap), locations |
| `transform/` | dbt project: staging, intermediate and gold models, seeds, tests |
| `orchestration/` | Airflow DAGs, maintenance, quality checks, CORPUS refresh, serving copies |
| `serve/`, `web/` | FastAPI app and the React front end |
| `ops/` | Feed-age, status and health jobs run on the VM |
| `bench/` | Replay benchmark and report generator |
| `infra/` | Compose stack, Dockerfiles, VM setup, systemd units, Caddy |
| `contracts/` | JSON Schema data contracts |
| `tests/` | 318 unit and 6 integration tests (plus 27 web tests in `web/`) |

## Running it

Setup, deployment, operations and recovery: [docs/development.md](docs/development.md). In short: `make setup && make test` on a laptop; on a VM `make up`, `make stream`, `make airflow`, `make silver`, `make public`.

## Data and licensing

Contains Network Rail open data (TRUST train movements, CORPUS locations) and Department for Transport NaPTAN station coordinates, used under the [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/). Operator names from the Open Rail Data wiki (CC BY-SA).

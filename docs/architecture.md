# Architecture

## 1. Purpose

Near-real-time delay visibility for a route control manager ([brief.md](brief.md)): live train-movement events in; punctuality, delay hotspots, reactionary delay, single-journey explanations and data health out, with freshness within minutes. Since 2026-12-13 it is also a public product at https://railstream-gb.duckdns.org (unofficial; Network Rail open data).

## 2. Overview

```
              CAPTURE VM (Oracle Always Free, E2.1.Micro 1 GB) — 24/7
Network Rail ───► stomp_bridge ──┬──► raw archive date=/hour= JSONL.gz  (source of truth)
STOMP (TRUST)     durable sub,   │       └─ hourly, append-only ──► Object Storage (ADR-013)
                  fsync, then ACK└──► private network, TCP 29092 only ───────────────┐
──────────────────────────────────────────────────────────────────────────────────────┼──
              PROCESSING VM (Oracle Always Free, A1 ARM 2 OCPU / 12 GB) — Docker Compose ◄┘
Redpanda (Kafka API + Schema Registry, JSON Schema contracts)
  raw.trust.movement ─┬─► dlq.trust.movement
                      ▼
Spark Structured Streaming, 1-minute triggers
  bronze: raw payload + Kafka lineage (exactly once per offset)
  silver: parse · validate · dedupe · revisions · guarded watermark · CORPUS enrich (MERGE)
                      ▼
Iceberg tables on SeaweedFS (S3 API), Lakekeeper REST catalog (state in Postgres)
  bronze.trust_movement · silver.trust_movement (current calls) · silver.movement_revisions
  · silver.rejected_messages · ref.locations (CORPUS versions) · ops.* (run history)
                      ▼
Airflow: dbt-duckdb gold every 15 min (rolling 3-day window) → gold.* Iceberg tables
  punctuality_hourly · delay_hotspots · reactionary_delay · incident_events · locations
  → local DuckDB serving copies: gold-<t>.duckdb, journeys-<t>.duckdb (ADR-020)
  nightly Iceberg maintenance · daily quality checks · CORPUS refresh
                      ▼
FastAPI (read-only DuckDB) + React app ──► Caddy (HTTPS, Let's Encrypt) ──► public
  Network Pulse · live delay map · journeys ("why was my train late?") · rankings
  · Data Explorer (SQL sandbox, login) · system status

Monitoring: feed age and disk every minute → Oracle Monitoring alarms → email (ADR-014);
            status page from host facts + lake (gold freshness, checks, maintenance)
Laptop: code and tests only (commit, push; make tunnel / make sql to look)
```

## 3. Layers

| Layer | What it holds | Key rules | Decisions |
|---|---|---|---|
| Capture | Every STOMP frame, one JSON line, per UTC hour | Write and fsync, then ACK; publish to Kafka after; one bridge only; watchdog | ADR-005, ADR-012, F5, F6, F41 |
| Kafka | Raw messages keyed by train, 3 partitions, 7 days | Idempotent producer, acks=all; contracts checked BACKWARD_TRANSITIVE | ADR-001, ADR-006 |
| Bronze | Raw payload, receive time, Kafka partition/offset | Append only; one file per batch; partitioned by ingestion day | ADR-007, F16, F17 |
| Silver | One row per planned call (current) and every distinct revision | Identity = train, location, planned event type, planned time; newest queue timestamp wins; rejects to a table then the DLQ (at least once) | ADR-008, ADR-009, ADR-016 |
| Gold | Hourly punctuality, delay gained per location, knock-on clusters and their events, locations with coordinates | Built by dbt-duckdb, rolling 3-day window, golden-day test, reconciliation tests | ADR-004, ADR-017, ADR-018, metrics.md |
| Serving | Local DuckDB copies of gold and of 14 days of silver | Versioned files plus a pointer; the API switches within 10 s | ADR-020 |
| Product | API and web app, Explorer, status page | Read-only keys, bound parameters, rate limit, HTTPS | ADR-019, ADR-021 |

**Silver's late-data policy, from measurement** (three captured days, 1.97 M movements): receive minus event time is p50 27 s, p95 96 s, p99 286 s, but 14,072 movements arrived over 15 minutes late and one almost 7 days late. So a 15-minute watermark bounds only the live duplicate state; replay, corrections, late and future reports bypass it, and permanent dedupe rests on Iceberg MERGE by identity (ADR-009). Actual time cannot be part of the identity: 474 of 661 corrected call groups changed their actual time (F18).

## 4. Deployment and memory

- **Capture VM** (`railstream-capture`): the bridge container (256 MB cap) and the backup timer. Independent of the processing VM: if that is down, capture and the archive continue and the gap is replayed later (F28).
- **Processing VM** (`railstream-core`): the whole Compose stack with per-service memory limits; profiles `stream`, `airflow`, `serve`, `public`, `tools`. It uses the whole Always Free ARM allowance, so the design has to fit 2 OCPUs (gold builds, silver and API queries share them).
- **Access:** SSH, and 80/443 to Caddy. The API, Airflow, Lakekeeper, SeaweedFS and Kafka listen on localhost or the private subnet only (F49).
- **Failure model:** the processing VM is a single point of failure for availability, not for data: everything on it is derived from the archive and can be rebuilt by replay. The capture VM is the real single point of failure (a 5-minute broker hold); it has a watchdog, restart policy, freshness alarm and hourly off-VM backup.

## 5. Delivery guarantees

| Hop | Guarantee | How |
|---|---|---|
| Network Rail → bridge | At least once | Durable subscription; ACK after fsync (5-minute broker expiry: longer outages are gaps) |
| Bridge → Kafka | At least once | After the ACK, asynchronously (ADR-005); idempotent producer with acks=all, so producer retries add no duplicates; undelivered windows are logged and replayed from disk (F12) |
| Kafka → Iceberg (Spark) | Exactly once per Kafka offset | Checkpointed offsets + atomic Iceberg commits (verified by SIGKILL tests, F17, F37) |
| End to end | Effectively once per real event | Silver dedupes redeliveries and applies corrections (metrics.md §1) |

## 6. Deviations from the original specification

The roadmap spec is the source of truth. Changes, with the reason and the date accepted:

| Spec | Change | Reason | Accepted |
|---|---|---|---|
| Everything runs on Compose locally (cloud only for an optional 48 h run) | The STOMP bridge runs 24/7 on an Oracle Cloud **Always Free** VM | A laptop cannot capture around the clock, and the feed has no history; £0 | 2026-11-05 |
| Processing on the laptop (Compose) | The whole Compose stack runs on a second Always Free VM (Ampere A1, 2 OCPU / 12 GB, ARM); no laptop in the data path (ADR-012) | User requirement (no laptop in the middle); £0 indefinitely | 2026-11-17 |
| Reference data includes SMART | SMART is OPTIONAL | Only useful with the TD feed, which is not used | 2026-11-03 |
| Punctuality "by operator, route and hour" | By operator, location and hour | TRUST carries no route names; invented route groupings would be guesswork | 2026-11-05 |
| MinIO as local object storage | **SeaweedFS** (S3-compatible, Apache-2.0) | MinIO's community images are no longer published (F7); every engine talks plain S3 | 2026-11-05 |
| Avro or Protobuf schemas in the registry | **JSON Schema** in the registry, with compatibility checks | The raw topic keeps the feed's JSON byte for byte; re-encoding would lose fidelity. Compatibility checking needed one addition (F15, ADR-006) | 2026-11-09 |
| Validate gold against official delay attribution | Pattern check against the newest period file, labelled as different dates | Attribution is published ~3 months late (F4) | 2026-11-05 |
| Soda checks for data quality | Plain SQL checks run daily by Airflow, results kept in `ops.quality_checks` | Same function with no new tool in the pinned Airflow image (F37) | 2026-11-26 |
| FastAPI endpoints over gold + basic dashboard; Prometheus + Grafana | A product (Network Pulse, live map, journeys, rankings, Data Explorer behind a login, status page); Grafana dropped in favour of the status page and Oracle alarms; NaPTAN coordinates added | User requirement (a public product); Grafana would duplicate alerting and cost RAM on the 2-OCPU VM; CORPUS has no coordinates | 2026-11-26 |

Additions not in the spec: Redpanda Console in a `tools` profile, the Lakekeeper catalog (the spec names no catalog; ADR-003), local serving copies (ADR-020) and public hosting (ADR-021).

# Metric definitions

*Version 1, 2026-11-05.* Every gold table implements a definition here; if the SQL and this document disagree, one of them is a bug. Field names refer to the TRUST movement message (data-sources.md). Parameters marked **v1** are first choices to be revisited with captured data; changes are logged at the bottom.

## 1. Conventions

- **Time:** stored in UTC (TRUST timestamps converted with the BST rule in data-sources.md); **reported in UK local time** (`Europe/London`), because controllers think in local time. "Hour" and "date" in gold tables are local.
- **Delay is in whole minutes.** TRUST rounds to the minute, so 1 minute late may be 31 s; no metric claims sub-minute precision.
- **Sign:** positive = late, negative = early.
- **One row per real event:** silver removes redeliveries and applies corrections (latest report for the same train, location and planned event wins) before any metric is computed.

## 2. Scope filters

| Filter | Rule | Evidence / reason |
|---|---|---|
| **Passenger train** | Headcode class (3rd character of `train_id`) is `1`, `2` or `9` **and** the operator is a passenger operator (`ref.operators.is_passenger`, i.e. ATOC code ≠ `ZZ`) | In one hour, passenger operators reported almost only classes 1/2/9 (+5 = empty stock) and freight operators mostly 0/3/4/6/7; each rule alone has exceptions (e.g. 6 class-1 movements by GB Railfreight), so both are required |
| **Off-route reports** | Excluded (`variation_status = 'OFF ROUTE'`) | TRUST reports them with variation 0, which would count as on time |
| **Unplanned locations** | Excluded from delay metrics when `planned_timestamp` is empty | No plan, no delay |
| **Implausible delays** | Excluded from delay metrics when the delay is **12 hours or more** either way (`implausible_delay_min`); kept in silver | Feed artefacts, not lateness: `timetable_variation` stops at 999 (actual minus planned was 1,415 and 2,907 minutes), or a train was matched to another day's schedule (355T452Q21 ran on 21 Nov against its 22 Nov plan). 32 reports over 10 hours in 14.4 M; early running up to 2 hours is real (mostly freight) and kept (findings F34) |

Punctuality uses passenger trains only (as official measures do). Hotspots include all trains, because freight delays occupy the same track, with a passenger-only column alongside.

## 3. Delay

| Name | Definition |
|---|---|
| `delay_wtt_min` | `timetable_variation` with sign: `LATE` → +n, `EARLY` → −n, `ON TIME` → 0. Against the **working timetable** (`planned_timestamp`), which includes passing points |
| `delay_gbtt_min` | `actual_ts − gbtt_ts` in whole minutes, only where `gbtt_timestamp` is present (passenger stops). Against the **public timetable** passengers see |
| `delay_gained_min` | For consecutive reports of the same `train_id` ordered by `actual_ts`: the step `delay_wtt_min − previous delay_wtt_min` when it is **3 minutes or more** (smaller steps are minute-rounding noise: TRUST times are whole minutes, so a train steadily ~2 minutes late reads 2, 3, 2, 3 …; findings F33), attributed to the later report's location. A train's **first report**, or one more than 6 hours after the previous (the `train_id` was reused: its last two characters are the day of month), starts its journey: if it is a **departure**, its lateness `delay_wtt_min` (if 3 minutes or more) is gained there (the train left late; 97.7 % of such reports are at the origin its activation names, findings F33); if it is an arrival, it gains nothing |
| `origin_delay_min` | The part of `delay_gained_min` from trains starting their journey late (hotspots column) |
| `delay_recovered_min` | Steps down of 3 minutes or more (time made up) |

**Threshold trade-off:** delay that creeps up by 1-2 minutes at each of several reports is real but not counted. Official delay attribution likewise records delays of a few minutes or more at a point, not every minute. The raw step stays available as `delay_change` in the intermediate model.

**Why two timetables:** punctuality is about what passengers were promised (public timetable). Where delay is *created* is an operational question, and passing points (junctions) only exist in the working timetable.

## 4. Punctuality (brief Q3): `gold.punctuality_hourly`

- **Unit:** one passenger train arriving at its destination: a movement with `planned_event_type = 'DESTINATION'` and `event_type = 'ARRIVAL'`.
- **On time (PPM-style):** `delay_gbtt_min ≤ 5` for regional and London & South East operators, `≤ 10` for long-distance operators. The operator's group is in `ref.operators.service_group` (v1 classification by operator; operators running both kinds of service are treated as regional, a documented simplification).
- **If `gbtt_timestamp` is missing at the destination:** use `delay_wtt_min` and count how often this happens (`arrivals_wtt_fallback`).
- **Grain:** local date × local hour of arrival × operator × destination (`destination_stanox`, name, CRS).
- **Columns:** `arrivals`, `on_time_arrivals`, `on_time_pct`, `avg_delay_min`, `sum_delay_min` (so readers can re-aggregate the average over hours, operators or destinations), `p90_delay_min`, `arrivals_wtt_fallback`, `latest_received_at`.
- **Operators:** `ref.operators` is the dbt seed `operators` (from the Open Rail Data wiki's TOC Codes page; one row per sector code, the active company where the page lists two). Long-distance (10 min): Avanti West Coast, LNER, CrossCountry, TransPennine Express, Lumo (both codes), Hull Trains, Grand Central (both codes), Caledonian Sleeper, Eurostar. GWR and EMR run both kinds of service and count as regional.

**Known difference from official PPM:** PPM counts cancelled and part-cancelled trains as failures. v1 reports punctuality over arrivals and cancellations separately (§7), because matching a cancellation to the hour its train would have arrived needs the schedule. Labelled "PPM-style", never "PPM".

## 5. Delay hotspots (brief Q2): `gold.delay_hotspots`

- **Grain:** local date × local hour × location (`loc_stanox`, with name and CRS from CORPUS).
- **Columns:** `delay_gained_min` (sum of `delay_gained_min` at the location), `trains_gaining_delay` (distinct trains with a gain > 0), `passenger_delay_gained_min`, `delay_recovered_min`, `rank_in_hour` (1 = most delay gained).
- **Reading:** a hotspot is where delay is **created**, not where late trains are seen. A late train passing a location without losing more time adds nothing.

### 5b. Rankings (`/api/rankings`)

- **Kinds:** operators and stations by on-time % (§4; a station's figure covers trains whose journey **ends** there), places by delay created (§5; rank 1 = most).
- **Periods:** the last 1, 7 or 14 days ending on the chosen day, compared with the same number of days before; movement = previous rank − rank (positive = towards rank 1). One read of 28 days of gold gives both periods and a 28-day daily trend.
- **Minimum volume:** an operator needs 50 arrivals per day of the period and a station 10 to be ranked, so a few trains cannot decide a place; a key not ranked in the previous period shows as "new".
- **Ties:** more arrivals first, then name, so the order is stable.

## 6. Reactionary delay (brief Q1): `gold.reactionary_delay`

TRUST records what happened, not why, so reactionary delay is an **inference**. Official attribution is done by people using the Delay Attribution Guide; this heuristic approximates one part of it: trains queuing behind a problem at the same place.

**Heuristic v2 (same-location clustering, capped):**
1. A **delay event** is a report with a step of 3+ minutes (`delay_gained_min > 0`, the same threshold as §3).
2. An **incident cluster** at a location starts with a delay event when no cluster is open there, and stays open while further delay events occur at that location within **30 minutes** (v1) of the previous one.
2b. **(v2)** A cluster lasts at most **2 hours**: it is split into 2-hour windows counted from its first event, and each window is a cluster with its own primary train. (v1 had no cap; a busy station then never closed its cluster, findings F30.)
3. The first train's gain is the **primary delay**; gains by other trains in the cluster are **reactionary delay**.

- **Columns:** `loc_stanox`, `location_name`, `crs`, `cluster_start`, `cluster_end`, `local_date`, `local_hour` (of the cluster start), `primary_train_id`, `primary_delay_min`, `reactionary_trains`, `reactionary_delay_min`, `passenger_reactionary_delay_min`, `delay_events`.
- Delay gained comes from the same intermediate model as the hotspots (`int_delay_changes`), so the two tables always agree.
- **Q1 answer:** locations ranked by `reactionary_delay_min` for clusters starting 06:00–10:00 local.
- **Limitations (stated wherever the metric is shown):** misses delay that spreads to *other* locations along the line; can merge independent problems at busy junctions; ignores train-unit and crew links between services (those need schedule associations); the 2-hour cap splits a genuinely long disruption into several clusters, each with its own "primary" train (v1 without the cap merged a whole day at York into one incident, findings F30). Validated only as a pattern check against official attribution (findings F4): it finds about an eighth of the officially attributed reactionary share (8.8 % vs 66.5 %, findings F31), so treat it as a lower bound.

### 6b. Incident detail and spread: `gold.incident_events`

One row per delay event inside each §6 cluster, in order: the detail the map replays train by train (the ripple) and that "Why was my train late?" looks up. Both tables read one intermediate model (`int_cluster_events`), so the events always add up to their cluster row (dbt test `assert_incident_events_reconcile`).

- **Key:** `loc_stanox`, `cluster_start`, `event_seq` (1 = the event that opened the cluster). Events are ordered by time, then train, then the train's own report order: a total order, so the same silver always gives the same primary train.
- **Event columns:** `train_id`, `headcode`, `toc_id`, `is_passenger`, `is_primary_train` (the train that opened the cluster; its later gains in the same cluster are neither primary nor reactionary, as in §6), `event_ts`, `gain_min`, `delay_min` (the train's lateness after the event).
- **Where the delay went (spread):** the same train's journey after the event, to its latest report so far (a gap over 6 hours starts a new journey, as in §3): `last_stanox`, `last_location_name`, `last_crs`, `last_ts`, `last_delay_min` (working timetable), `last_delay_gbtt_min` (public timetable, when the last report is a passenger stop), `later_gain_min` and `later_recovered_min` (steps of 3+ minutes after the event, anywhere).
- **Spread between places:** a train that is delayed in one cluster and appears again in a later cluster elsewhere links the two. This partly answers §6's first limitation; it remains an inference about the same train, never about unit or crew links.
- Headcodes are not unique (two trains called 1A00 ran on 18 Nov, on different lines): everything follows `train_id`.
- For a train still running, "last" is where it is now, not its destination; the 15-minute rebuild moves it on.

### 6c. One journey: "Why was my train late?" (`/api/journeys/{train_id}`)

The story of one train on one day, built from facts above, never from a guess about causes.

- **Which train:** a headcode is not unique (three 1Y07s ran on 18 Nov), so search lists every `train_id` with that code; a `train_id` ends with the day of the month it was activated for, which decides its day even when it left after midnight. Reports are read from silver from 00:00 that day to 12:00 the next.
- **Delay changes:** the §2 scope filters and the §3 rules of `int_delay_changes` (total order, 6-hour reset, a first departure gains its lateness, steps of 3+ minutes), applied in the API to one train because storing every report for every train in gold would be rewritten every 15 minutes. The thresholds are read from the same dbt variables in a unit test.
- **Losses and incidents:** each loss of 3+ minutes is matched to its `gold.incident_events` row: the train **started** the incident (first event), was **caught** in one already open (with the train that opened it and how many trains it caught), or is **not in gold yet** (the 15-minute lag), shown as such.
- **Breakdown:** lateness at the passenger's station (working timetable) = lateness at the first report + losses − recoveries + the net of steps under 3 minutes. The headline and the Delay Repay band use lateness against the public timetable at that station; the band is named, not a payment (schemes differ by operator).
- **Golden journey** (`scripts/check_api_golden.py`): 121Y07M618 on 18 Nov: +18 Alnmouth in 1A00's incident from 06:33, −3 Newcastle, +3 York in 1V48's incident from 07:40, arrived King's Cross 10:29 against the public 10:03 (26 min).

## 7. Cancellations (brief Q4)

- A train is **cancelled** if its latest status message is a cancellation (`0002`) not followed by a reinstatement (`0005`) for the same `train_id`.
- **Columns:** count by local date × hour × operator × `canx_type` (e.g. `AT ORIGIN`, `EN ROUTE`) × `canx_reason_code`, plus location.

## 8. Data health (brief Q5)

| Metric | Definition |
|---|---|
| **Freshness** | Now − latest `received_at` that has reached each table; shown next to every number |
| **End-to-end latency** (per event) | Time the event is queryable in gold − `actual_ts`. Target: **≤ 5 min at p95** (brief; measured on Day 13) |
| **Feed gap** | A period with no frames while connected longer than N s (v1: N from observed traffic, excluding the Sunday ~02:00 outage), or a disconnection logged as `DATA GAP` |
| **Message rate drop** | Frames per minute falling to about half the recent rate (findings F6: a second bridge splits the feed) |
| **Dead-letter rate** | Messages in `dlq.*` ÷ all messages, by rejection reason |
| **Duplicate rate** | Raw movement messages ÷ distinct event keys |

### 8b. System status (`/api/status`, task 12c.4)

Each layer is **ok** within its normal rhythm, **late** past it and **down** well past it. Ages from the minute job's file are increased by the file's own age, so a stopped monitor can only make a layer look older, never fresher. No file change for 3 minutes means the monitoring job itself is not reporting.

| Layer | Age measured | ok up to | late up to | Why |
|---|---|---|---|---|
| Feed | Now − newest message in `raw.trust.movement` (Kafka) | 2 min | 10 min | 2 min is the feed-stale alarm (ADR-014) |
| Bronze | Now − last Iceberg commit | 5 min | 15 min | streams with a 1-minute trigger |
| Silver | Now − last Iceberg commit | 5 min | 15 min | streams with a 1-minute trigger |
| Gold | Now − last commit of `gold.punctuality_hourly` | 30 min | 90 min | built every 15 min (~5 min each); no builds 03:00–03:59 UTC (ADR-018) |
| End to end | Now − newest `received_at` included in gold | 30 min | 90 min | what a reader of the app actually sees |

The headline is **down** if anything is down: the monitor, the lake, a firing alarm, an unhealthy container. It is **late** for a late layer, a failed quality check, a failed latest job run or a disk at 85 % or more. Each problem is listed. The 24-hour charts plot the worst minute of every 5 minutes.

## 9. Locations and cities

- Metrics are computed per location (STANOX). Each STANOX maps to exactly one CORPUS row (rule fixed on Day 6; findings F3).
- **City groups** (`ref.city_groups`, a small hand-maintained seed: CRS → city) let a controller ask about "London" or "Birmingham". v1: London = its 13 main termini (EUS, KGX, STP, PAD, LST, WAT, VIC, LBG, CHX, FST, MYB, CST, BFR); Birmingham = BHM, BMO, BSW, BHI; other cities their main station(s). Junctions and freight points belong to no city.

## 10. Silver late-event and reference policy

The 15-minute watermark limits recent live duplicate state, not accepted history.
Only ordinary live reports from the last 7.5 minutes, with an actual timestamp
no later than Spark's batch clock, enter the stateful branch. Replay, corrections,
timestamp-review records, future reports and older reports bypass that branch
and still reach durable revision/current MERGEs. `processing_route` and per-batch
route counts expose those decisions. A far-future record cannot advance the
live watermark; replay after state eviction cannot add another current call.

Correction precedence uses source queue time, never replay receipt time or Kafka
offset. Equal-time conflicting revisions remain flagged, and off-route identities
remain unresolved. These quality flags must be considered by later gold models;
passing through silver does not make a report suitable for every metric.

CORPUS joins preserve unknown locations with `location_matched=false` and null
names. Every enriched row records its reference version. Refreshing CORPUS affects
subsequent processing/replay of current rows; stored revision enrichment is
immutable. See [silver-design.md](silver-design.md) and ADR-009 for details.

## 11. Replay benchmark (Day 13, `bench/`)

The streaming path (Kafka → Spark bronze → Spark silver) on the processing VM, fed with captured traffic.
- **Same production code and settings:** image, 1-minute triggers, batch caps and memory.
- **Its own data:** topic `bench.trust.movement` and tables `bench_bronze` / `bench_silver`.
- **The live streaming jobs and gold builds are paused** during the run (the VM cannot hold two copies), so the numbers describe the pipeline alone on 2 OCPUs.

**Scenarios** (`bench/scenarios.py`): each replays its own window of a captured weekday, so no message is sent twice.
- At 1×, 10× and 50×: 15 minutes of sending each.
- At full speed: a 12-hour backlog to drain.

**Measures** (`bench/metrics.py`), from a sample every 10 s and the replay's own log of when each frame was sent:

- **Freshness** of a layer at time *t*: *t* minus the send time of the newest message visible in it.
  - Bronze uses the Kafka produce time it stores (`kafka_ts`).
  - Silver keeps the original receive time, which the replay log maps to its send time.
  - p50 and p95 are taken over the samples while the replay is sending. The value at the end of the replay shows whether a backlog built up.
  - With 1-minute triggers in both jobs, freshness has a floor of roughly one to two trigger intervals plus the batch durations.
- **Lag:** messages sent but not yet in bronze.
- **Caught up:**
  - Bronze holds every sent message.
  - Silver shows the window's last minute, which tolerates a quiet end of feed.
  - **Drain** is the time from the end of the replay to silver catching up.
- **Throughput:** messages of the window per second of wall time, from the start of sending until a layer caught up. **× real time** is the feed duration divided by that time. For the full-speed scenario this is the maximum sustainable rate with production settings.
- **Micro-batches:** rows and duration per batch, from each job's log line.

Results are written to `results/bench/<run>/*.parquet` with `run.json` (commit, image, settings). `make report` generates `docs/benchmark.md` from them alone.

## Change log

- v1 (2026-11-05): first definitions.
- 2026-11-16: implemented late-event bypass and reference-version provenance.
- 2026-11-23: punctuality grain adds the destination (the accepted operator/location/hour deviation) and `sum_delay_min`/`latest_received_at`; operator classification v1 fixed in the seed; delay gained resets after a 6-hour gap. First gold build (findings F29).
- 2026-11-23: `gold.reactionary_delay` built with heuristic v1 as defined above (findings F30). A maximum cluster length (v2) is proposed, not applied.
- 2026-11-23: heuristic v2 accepted and applied: clusters capped at 2 hours (findings F30).
- 2026-11-23: pattern check against official attribution P05 (findings F31). Known gap: origin late starts (25.7 % of official delay minutes) count as zero gained; a fix is proposed, not applied.
- 2026-11-24: origin late starts accepted: a train's first report gains its lateness when it is a departure; new hotspots column `origin_delay_min`. Gold rebuilt for all dates (findings F33).
- 2026-11-25: delay gained and recovered count only steps of 3+ minutes (`delay_step_threshold_min`); 56 % of raw gains were +1-minute rounding noise (findings F33). Gold rebuilt for all dates.
- 2026-11-26: reports with a delay of 12 hours or more are left out of delay metrics (feed artefacts, findings F34). Gold rebuilt for all dates.
- 2026-12-11: `gold.incident_events` (§6b): every event of every cluster and where each train carried its delay. The clustering moved into `int_cluster_events`, shared with `gold.reactionary_delay`; that table is unchanged (golden day 2026-11-18: 9,937 clusters, 0 rows different).
- 2026-12-11: §6c, one journey and its delay story (`/api/journeys`), on the same rules as §3 and the incidents of §6b.
- 2026-12-11: §5b, rankings with periods, minimum volume and rank movement.
- 2026-12-12: §8b, system status thresholds per layer.
- 2026-12-14: §11, replay benchmark definitions.

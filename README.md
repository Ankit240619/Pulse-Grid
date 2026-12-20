# PulseGrid

**Fleet telemetry and automated release-regression triage.**

PulseGrid ingests device performance telemetry from a 50,000-device fleet and keeps P50/P95/P99 rollups up to date. It detects statistically significant regressions in a new OS or app release, per hardware and region cohort. When it finds one, a triage agent works out the blast radius, ranks the commits most likely to have caused it, and files a single, deduplicated GitHub issue.

```
make up      # whole stack on Docker (Colima/Docker Desktop), ~5k events/s from 50k simulated devices
make demo    # inject a fault, watch it get detected, triaged and filed, then verified idempotent
```

---

## Architecture

```mermaid
flowchart LR
  SIM["Fleet simulator (Go)<br/>50k devices, chaos, fault injection"] -- "gzip Protobuf<br/>HTTP/2 h2c" --> GW
  CLI["pulsectl"] -. "fault add/clear" .-> SIM
  subgraph Ingest
    GW["Ingestion gateway (Go)<br/>auth, token bucket, validation"]
  end
  GW -- "valid (acks=all, LZ4, key=device_id)" --> RAW[("telemetry.raw")]
  GW -- "invalid + error headers" --> DLQ[("telemetry.dlq")]
  GW <-- "token bucket (Lua)" --> R[("Redis 8")]
  RAW --> SP["Stream processor (Go)<br/>Bloom dedup, 15-min watermark,<br/>10k-row / 5s micro-batches"]
  SP <-- "rotating Bloom filters" --> R
  SP -- "late events" --> LATE[("telemetry.late")]
  LATE --> SPL["Late backfill (Go)"]
  SP --> CH[("ClickHouse<br/>raw + t-digest MVs<br/>+ per-device MV")]
  SPL -- "is_late=1" --> CH
  CH --> ENG["Regression engine (Python)<br/>MWU per device, BH-FDR,<br/>2 consecutive windows"]
  PG[("Postgres<br/>releases, commits,<br/>regressions")] <--> ENG
  ENG --> DET[("regressions.detected")]
  DET --> TRI["Triage agent (Python)<br/>idempotent upsert, blast radius,<br/>Claude or heuristic, issue"]
  TRI <--> PG
  TRI -- "compare API" --> API
  TRI --> GH["GitHub issue<br/>(or dry-run markdown)"]
  API["Analytics API (FastAPI)"] --> CH
  API <--> PG
  API <-- "60s cache, single-flight" --> R
  CADDY["Caddy :8080"] --> GW
  CADDY --> API
```

| Stage | Component | Tech |
|---|---|---|
| 1 | Fleet simulator, `pulsectl` | Go, HTTP/2 cleartext, gzip Protobuf |
| 2 | Ingestion gateway | Go `net/http`, franz-go, Redis Lua token bucket, Schema Registry (Redpanda) |
| 3 | Stream processor + late backfill | Go, franz-go consumer groups, Redis Bloom, clickhouse-go |
| 4 | Storage | ClickHouse (ReplacingMergeTree, AggregatingMergeTree MVs), Postgres 16, Redis 8 |
| 5 | Analytics API | FastAPI, clickhouse-connect, psycopg 3, Redis |
| 6 | Regression engine | Python, SciPy (Mann-Whitney U, Benjamini-Hochberg), confluent-kafka |
| 7 | Triage agent | Anthropic Python SDK (Claude Opus 5.5, tool runner), deterministic fallback, GitHub REST |
| Ops | Observability | Prometheus, Grafana (3 provisioned dashboards), Redpanda Console |

## Quick start

Requirements: Docker with Compose (Colima, OrbStack or Docker Desktop; give it 4 CPUs and 8 GB), Go 1.27+, [uv](https://docs.astral.sh/uv/), and [buf](https://buf.build) for proto changes.

```bash
cp .env.example deploy/.env   # optional: ANTHROPIC_API_KEY, GITHUB_TOKEN/GITHUB_REPO
make up
```

| URL | What |
|---|---|
| http://localhost:8080/docs | API (Swagger). Ingest and analytics share this origin |
| http://localhost:3000 | Grafana: Fleet Health, Pipeline Health, Regressions |
| http://localhost:8088 | Redpanda Console: topics, DLQ, schema registry |

Inject and clear faults while the stack runs:

```bash
make fault     # pulsectl fault add --os 18.2 --model Phone16-Pro --metric battery_drain_pct_hr,cpu_wakeups_min --mult 1.25
./bin/pulsectl fault list
make clear
```

Without `ANTHROPIC_API_KEY`, triage uses the deterministic heuristic scorer. Without `GITHUB_TOKEN`/`GITHUB_REPO`, or with `DRY_RUN=true` (the default), issues go to `out/issues/<fingerprint>.md`.

## API

| Endpoint | Purpose |
|---|---|
| `POST /v1/ingest/batch` | gzip `TelemetryBatch` (headers `X-API-Key`, `X-Client-Id`). `202 {accepted, rejected, errors}`, `429` with `Retry-After` |
| `GET /v1/metrics/timeseries?metric=&group_by=&step=` | P50/P95/P99, events and devices per interval from the t-digest rollups |
| `GET /v1/releases/compare?release_id=&metric=&group_by=` | Baseline vs candidate per group: event percentiles, device-level center, Δ%, MWU p/q, significance |
| `GET /v1/regressions?status=open` | Regressions with statistics, blast radius, top suspect, issue link |
| `GET /v1/regressions/{id}/evidence` | Full evidence: test policy, observation history, attached slices, commits, query links |

## Design decisions

The spec's architecture holds up, but read literally it has correctness gaps. These are the decisions that close them.

**Statistics**
- **The device is the unit of analysis.** A device emits ~360 samples an hour, and treating them as independent makes p-values far too small. A second materialized view keeps per-device sums per 5-minute bucket. The engine tests per-device means, which is also about 1000x less data than raw events.
- **Multiple comparisons.** Each run tests releases x 5 metrics x (fleet + every model + every region), more than 100 tests. Benjamini-Hochberg FDR is applied across the whole run.
- **Repeated looks.** Re-testing every 5 minutes inflates false positives, so a regression must breach in **2 consecutive windows** before anything is emitted.
- **Defined effect size.** "≥10% degradation" is the relative change of the median of device means. Count metrics such as `ui_hang_count`, whose median is ~0, use means with a floor on the baseline. Rank-biserial r is reported as the standardized effect, and the test is one-sided.
- **Attribution, not just detection.** A fault on one model also shifts every region it ships in, and the fleet as a whole, by a diluted amount. Tested one slice at a time (marginally), those echoes look like separate regressions; in the live demo, four regions and the fleet all crossed +10%. Each breaching slice is therefore re-tested *without the devices of stronger breaching slices*. If the effect disappears, the slice is explained, logged, and not emitted. A fleet breach counts as fleet-wide only if breaching groups cover ≥80% of devices in every dimension (the same rule blast radius uses).
- **Concurrent control, sealed windows.** The baseline is the registry's `baseline_version`, compared over the same window and slice, which cancels daily cycles. Only windows the 15-minute watermark has passed are analyzed.

**Data plane**
- **No data loss through the Bloom filter.** IDs go into the Bloom filter only *after* the ClickHouse insert succeeds, and offsets are committed after that. Adding before the insert would make a crash-then-replay drop events that were never stored. Duplicates inside one batch are caught by an in-memory set; one device's retries always land on the same partition and the same consumer.
- **The rolling window is built from rotating filters.** Redis Bloom has no per-item TTL, so there are 7 filters of 10 minutes each with key expiry. That is about 32 MB for an hour at 5k events/s, versus about 1.5 GB for exact `SET NX` keys.
- **Late data is not thrown away.** Events behind the watermark go to `telemetry.late`, as the spec requires. A backfill consumer also inserts them with `is_late=1`, and AggregatingMergeTree folds them into the correct old buckets.
- **Validation follows the wire format.** proto3 has no `required` and `uint32` can't be negative, so a "negative latency" arrives as 4294967295. The gateway enforces presence, upper bounds and event-time bounds [now-7d, now+5m]. The time bound also stops one skewed device clock from dragging the watermark forward.
- **Durable 202s, bounded inputs.** The gateway responds after Kafka acks (`acks=all`). Compressed bodies are capped at 1 MB and decompressed bodies at 8 MB (gzip-bomb guard).

**Triage**
- **Exactly one ticket per regression.** A partial unique index `UNIQUE (fingerprint) WHERE status='open'` plus `INSERT ... ON CONFLICT` makes open-or-update atomic. Filing is claimed with `SELECT ... FOR UPDATE SKIP LOCKED`, so racing workers can't both file, and a crash releases the claim for the next detection to resume. Slice regressions under an open fleet-level ticket are attached to it instead.
- **One fault, one ticket.** A single fault usually moves several metrics: here wakeups, battery, and thermal state downstream of them. A new regression with the same release and slice as an open ticket is attached to it as a co-symptom, with a comment on the issue, instead of opening a second one. Blast-radius tables mark groups that only look worse because of the affected slice as `echo`. Setting a regression to `suppressed` mutes its fingerprint.
- **The LLM never writes.** Claude gets read-only tools (commit lookup, cohort comparison) and must finish with a strict `submit_triage` tool call. Code renders and files the issue; the model never sees the GitHub token. Commit text is wrapped and labeled as untrusted data. Refusals, API errors and missing credentials fall back to the heuristic scorer, and `triage_mode` records which path ran.

## Measured on a laptop (Colima, 4 vCPU / 8 GB, 50k devices)

| | Result |
|---|---|
| Ingest | ~5,000 events/s (830 req/s); client latency: 98.9% of requests < 10 ms, 99.9% < 50 ms |
| Stream processor | Backlog drained at ~34k rows/s; ~17.5k rows per ClickHouse insert |
| Deduplication | 2% injected duplicates dropped; ClickHouse `count() == uniqExact(event_id)` at 19.4M rows |
| DLQ | 0.52% of events (0.5% poison + corrupt bodies); every poison type caught by its own field check |
| Late data | 440k events held 15-60 min: 99.4% routed to `telemetry.late` and backfilled with `is_late=1` (the other 0.6% were poison, rejected at the gateway) |
| Null runs | 0 breaches across 110 tests per window before the fault was injected |
| Detection | Fault injected 07:50 UTC; ticket filed 08:15, about 25 min (30-min window, 15-min watermark, 2 confirmations) |
| Triage | Slice-specific; planted commit ranked first (65%); battery and wakeups attached as co-symptoms; 4 regions and the fleet echo explained; repeat detections update the same ticket |

## Repository layout

```
proto/pulsegrid/v1/telemetry.proto   event contract (buf lint + breaking checks in CI)
go/cmd/{simulator,gateway,streamproc,pulsectl}
go/internal/{validate,ratelimit,dedup,watermark,chsink,kafkax,faults,sim,...}
py/src/pulsegrid/{common,api,engine,triage}
deploy/   docker-compose.yml, ClickHouse DDL, Postgres migrations + seed, Grafana, Caddy, Prometheus
scripts/  demo.sh (end-to-end acceptance), gen_dashboards.py
```

## Testing

```bash
make test    # Go + Python suites; integration tests use the running stack (skipped if it is down)
make demo    # end-to-end acceptance against the running stack
```

CI runs every suite on each push and pull request against real **Redis, Postgres and ClickHouse**. The databases are loaded from the same migration, seed and DDL files as `docker-compose.yml` (`scripts/ci-services.sh`). `REQUIRE_INTEGRATION=1` turns "service unreachable" skips into failures, so a broken CI setup can't pass silently.

| Layer | What is covered |
|---|---|
| Gateway | Every poison type, gzip bombs, auth, 429 + `Retry-After`, DLQ routing |
| Stream processor | Flush order and crash safety (no Bloom or commit without a successful insert), in-poll and cross-poll dedup, late routing |
| Redis | Token-bucket limiter and rotating Bloom filters against a real Redis |
| ClickHouse writer | Go insert column mapping matches the schema; both materialized views pick rows up |
| Statistics | Power on a +25% shift, false-alarm rate under the null (Monte Carlo), sample gate, BH, zero-baseline guard |
| Attribution | Regional and fleet echoes explained by the faulty model; independent faults both kept; fleet-wide faults kept |
| Query layer + API | Synthetic fleet with a known fault in ClickHouse: compare (incl. `exclude`), cache hit equals miss, timeseries, validation, 404s |
| Engine | Real two-window run on Postgres + ClickHouse: confirms after 2 windows, doesn't double-count a window, suppresses echoes |
| Triage | 4 concurrent workers file exactly one issue; co-symptom attach; fleet parent; suppression; LLM to heuristic fallback |

Integration tests use throwaway release versions and clean up after themselves, so they are safe to run against a live demo stack.

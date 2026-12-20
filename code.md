# PulseGrid: Fleet Telemetry & Automated Release Regression Platform

## 1. System Overview
PulseGrid is a closed-loop observability platform that ingests high-cardinality device performance telemetry, computes real-time percentile rollups, detects statistically significant release regressions across hardware/OS cohorts, and triggers an agentic triage workflow to isolate blast radius and file root-cause GitHub Issues automatically.

## 2. End-to-End Data Flow

### Stage 1: Edge Fleet Simulator (Chaos & Fault Injection)
- Simulates 50,000+ edge devices emitting gzip-compressed Protobuf batches over HTTP/2.
- Injects production failure modes:
  - **5% Late-Arriving Data:** `event_timestamp` delayed by 15–60 minutes (offline devices reconnecting).
  - **2% Duplicate Retries:** Identical `event_id` re-transmitted on simulated timeout.
  - **0.5% Poison Pills:** Negative latencies, missing required fields, or corrupt payloads.
- Supports a live CLI/API fault-injection toggle (e.g., inject +25% battery drain on `os_version=18.2` + `device_model=Phone16-Pro`).

### Stage 2: Ingestion Gateway (Stateless Backend)
- Validates Protobuf schema against Schema Registry and checks domain bounds.
- Enforces per-client rate limiting via Redis token buckets (`429 Too Many Requests` on abuse).
- Routes invalid/malformed records with error metadata to Kafka topic `telemetry.dlq`.
- Publishes valid events asynchronously to Kafka topic `telemetry.raw` partitioned by `device_id` (`acks=all`, LZ4 compression).

### Stage 3: Stream Processing & Deduplication (Data Plane)
- Consumes from `telemetry.raw` using event-time watermarks (15-minute lateness tolerance).
- Drops immediate network-retry duplicates via Redis Bloom Filter (1-hour rolling window).
- Buffers validated records and flushes to ClickHouse in micro-batches (10,000 rows or 5 seconds) to prevent part fragmentation.
- Routes events exceeding the 15-minute watermark to a late-arrival audit topic (`telemetry.late`).

### Stage 4: Hybrid Storage Layer
- **ClickHouse (OLAP):** Stores raw deduplicated events in `ReplacingMergeTree` and automatically maintains 5-minute P50/P95/P99 t-digest rollups via Materialized Views.
- **PostgreSQL (OLTP):** Stores release registry, mock commit changelogs, active regression records, and deterministic `regression_fingerprint` keys to prevent duplicate bug filings.
- **Redis:** Caches hot dashboard/API cohort comparisons (60s TTL) and backs ingestion rate limits.

### Stage 5: Self-Serve Analytics REST API
Exposes clean domain endpoints over ClickHouse and Postgres:
- `POST /v1/ingest/batch` — Protobuf telemetry ingestion endpoint.
- `GET /v1/metrics/timeseries` — Returns P50/P95/P99 time-series from ClickHouse Materialized Views.
- `GET /v1/releases/compare` — Side-by-side cohort comparison (`baseline` vs. `candidate`) grouped by `device_model`, `region`, or `app_version`.
- `GET /v1/regressions` & `GET /v1/regressions/{id}/evidence` — Lists active regressions with statistical proof and associated release commits.

### Stage 6: Decoupled Statistical Regression Engine
- Runs on a 5-minute schedule per active candidate release.
- Enforces a **Minimum Sample Gate** (`>= 500` unique devices per cohort) to prevent early-rollout noise.
- Executes non-parametric **Mann-Whitney U test** on candidate vs. baseline metric distributions.
- Triggers an event on Kafka topic `regressions.detected` only when both **statistical significance** (`p < 0.01`) and **practical effect size** (`>= 10%` degradation) are breached.

### Stage 7: Agentic Triage & Auto-Bug Filing
Consumes from `regressions.detected`:
1. **Idempotency Check:** Queries Postgres by `hash(os_version, metric, affected_cohort)`. If an open ticket exists, updates impact metrics instead of opening a duplicate.
2. **Blast-Radius Isolation:** Calls `GET /v1/releases/compare` across hardware/region dimensions to determine if the bug is fleet-wide or slice-specific.
3. **Commit Correlation:** Fetches recent release commits from Postgres and correlates metric symptoms (e.g., `cpu_wakeups` + `battery_drain`) against commit diffs/descriptions.
4. **Actionable Ticket:** Calls GitHub REST API to open a structured Issue with cohort tables, p-value/effect size, suspected commit, and direct query links.

---

## 3. Core Data Contracts & Schemas

### Protobuf Event Contract (`telemetry.proto`)
```protobuf
syntax = "proto3";
package pulsegrid.v1;

message DeviceMetricEvent {
  string event_id = 1;           // UUIDv4 for idempotency
  string device_id = 2;          // Kafka partition key
  string device_model = 3;       // e.g., "Phone16-Pro"
  string os_version = 4;         // e.g., "18.2.0"
  string app_version = 5;        // e.g., "4.12.1"
  string region = 6;             // e.g., "us-east"
  int64 event_timestamp_ms = 7;  // Event time on device
  double battery_drain_pct_hr = 8;
  uint32 cpu_wakeups_min = 9;
  uint32 cold_launch_ms = 10;
  uint32 ui_hang_count = 11;
  uint32 thermal_state = 12;     // 0=nominal, 1=fair, 2=serious, 3=critical
}

message TelemetryBatch {
  repeated DeviceMetricEvent events = 1;
}

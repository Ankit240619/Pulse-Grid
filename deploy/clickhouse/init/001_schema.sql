-- PulseGrid ClickHouse schema.
-- Runs once on first container start (docker-entrypoint-initdb.d).

CREATE DATABASE IF NOT EXISTS pulsegrid;

-- ---------------------------------------------------------------------------
-- Raw, deduplicated events.
-- The stream processor's Bloom filter removes almost all duplicates before
-- insert. ReplacingMergeTree is the safety net for the rare replay after a
-- crash between the ClickHouse insert and the Bloom update: rows with the same
-- sorting key (which includes event_id) collapse at merge time. Queries that
-- need exact counts on this table use FINAL.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS pulsegrid.telemetry_raw
(
    event_id             UUID,
    device_id            String,
    device_model         LowCardinality(String),
    os_version           LowCardinality(String),
    app_version          LowCardinality(String),
    region               LowCardinality(String),
    event_time           DateTime64(3, 'UTC'),
    ingest_time          DateTime64(3, 'UTC') DEFAULT now64(3),
    battery_drain_pct_hr Float32,
    cpu_wakeups_min      UInt32,
    cold_launch_ms       UInt32,
    ui_hang_count        UInt32,
    thermal_state        UInt8,
    is_late              UInt8 DEFAULT 0
)
ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY toDate(event_time)
ORDER BY (os_version, app_version, device_model, region, toStartOfFiveMinutes(event_time), event_id)
TTL toDateTime(event_time) + INTERVAL 14 DAY;

-- ---------------------------------------------------------------------------
-- 5-minute cohort rollups: P50/P95/P99 t-digest states per metric.
-- Read with quantilesTDigestMerge(0.5, 0.95, 0.99)(<metric>_q).
-- Late events backfilled with is_late=1 merge into their original bucket.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS pulsegrid.metrics_5m
(
    bucket                 DateTime('UTC'),
    os_version             LowCardinality(String),
    app_version            LowCardinality(String),
    device_model           LowCardinality(String),
    region                 LowCardinality(String),
    events                 SimpleAggregateFunction(sum, UInt64),
    devices                AggregateFunction(uniq, String),
    battery_drain_pct_hr_q AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), Float32),
    cpu_wakeups_min_q      AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), UInt32),
    cold_launch_ms_q       AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), UInt32),
    ui_hang_count_q        AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), UInt32),
    thermal_state_q        AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), UInt8)
)
ENGINE = AggregatingMergeTree
PARTITION BY toDate(bucket)
ORDER BY (os_version, app_version, device_model, region, bucket)
TTL bucket + INTERVAL 90 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS pulsegrid.metrics_5m_mv TO pulsegrid.metrics_5m AS
SELECT
    toStartOfFiveMinutes(toDateTime(event_time, 'UTC'))         AS bucket,
    os_version,
    app_version,
    device_model,
    region,
    count()                                                     AS events,
    uniqState(device_id)                                        AS devices,
    quantilesTDigestState(0.5, 0.95, 0.99)(battery_drain_pct_hr) AS battery_drain_pct_hr_q,
    quantilesTDigestState(0.5, 0.95, 0.99)(cpu_wakeups_min)      AS cpu_wakeups_min_q,
    quantilesTDigestState(0.5, 0.95, 0.99)(cold_launch_ms)       AS cold_launch_ms_q,
    quantilesTDigestState(0.5, 0.95, 0.99)(ui_hang_count)        AS ui_hang_count_q,
    quantilesTDigestState(0.5, 0.95, 0.99)(thermal_state)        AS thermal_state_q
FROM pulsegrid.telemetry_raw
GROUP BY bucket, os_version, app_version, device_model, region;

-- ---------------------------------------------------------------------------
-- Per-device 5-minute sums. The regression engine's unit of analysis is the
-- device (not the event): per-device mean = sum(<metric>_sum) / sum(n) over
-- the analysis window. ~50k devices x 288 buckets/day.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS pulsegrid.device_metrics_5m
(
    bucket                   DateTime('UTC'),
    os_version               LowCardinality(String),
    app_version              LowCardinality(String),
    device_model             LowCardinality(String),
    region                   LowCardinality(String),
    device_id                String,
    n                        SimpleAggregateFunction(sum, UInt64),
    battery_drain_pct_hr_sum SimpleAggregateFunction(sum, Float64),
    cpu_wakeups_min_sum      SimpleAggregateFunction(sum, UInt64),
    cold_launch_ms_sum       SimpleAggregateFunction(sum, UInt64),
    ui_hang_count_sum        SimpleAggregateFunction(sum, UInt64),
    thermal_state_sum        SimpleAggregateFunction(sum, UInt64)
)
ENGINE = AggregatingMergeTree
PARTITION BY toDate(bucket)
ORDER BY (os_version, app_version, device_model, region, bucket, device_id)
TTL bucket + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS pulsegrid.device_metrics_5m_mv TO pulsegrid.device_metrics_5m AS
SELECT
    toStartOfFiveMinutes(toDateTime(event_time, 'UTC')) AS bucket,
    os_version,
    app_version,
    device_model,
    region,
    device_id,
    count()                                     AS n,
    sum(toFloat64(battery_drain_pct_hr))        AS battery_drain_pct_hr_sum,
    sum(toUInt64(cpu_wakeups_min))              AS cpu_wakeups_min_sum,
    sum(toUInt64(cold_launch_ms))               AS cold_launch_ms_sum,
    sum(toUInt64(ui_hang_count))                AS ui_hang_count_sum,
    sum(toUInt64(thermal_state))                AS thermal_state_sum
FROM pulsegrid.telemetry_raw
GROUP BY bucket, os_version, app_version, device_model, region, device_id;

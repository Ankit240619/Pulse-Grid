#!/usr/bin/env bash
# Creates PulseGrid topics (idempotent) and sets the Schema Registry's global
# compatibility level. The gateway registers telemetry.proto at startup.
set -euo pipefail

RPK=(rpk -X brokers=redpanda:9092 -X registry.hosts=redpanda:8081)
DAY_MS=86400000

create() {
  local topic=$1 partitions=$2 retention_ms=$3
  if "${RPK[@]}" topic describe "$topic" >/dev/null 2>&1; then
    echo "topic $topic exists"
  else
    "${RPK[@]}" topic create "$topic" -p "$partitions" -r 1 -c "retention.ms=$retention_ms"
  fi
}

create telemetry.raw          12 "$DAY_MS"
create telemetry.dlq           3 $((7 * DAY_MS))
create telemetry.late          3 $((7 * DAY_MS))
create regressions.detected    3 $((7 * DAY_MS))

"${RPK[@]}" registry compatibility-level set --global --level BACKWARD
echo "bootstrap complete"

#!/usr/bin/env bash
# Prepare databases for CI integration tests, using the same schema files as
# deploy/docker-compose.yml.
#   clickhouse: start ClickHouse (ports 8123/19000) and load deploy/clickhouse/init
#   postgres:   run dbmate migrations + demo seed against the Postgres service on :15432
# Usage: scripts/ci-services.sh clickhouse postgres
set -euo pipefail
cd "$(dirname "$0")/.."

PG_URL="postgres://pulsegrid:pulsegrid@localhost:15432/pulsegrid?sslmode=disable"

wait_for() {  # wait_for <description> <command...>
  local what=$1; shift
  for _ in $(seq 1 60); do
    if "$@" >/dev/null 2>&1; then echo "$what ready"; return 0; fi
    sleep 2
  done
  echo "timed out waiting for $what" >&2
  return 1
}

for svc in "$@"; do
  case "$svc" in
    clickhouse)
      docker run -d --name ci-clickhouse -p 8123:8123 -p 19000:9000 \
        -e CLICKHOUSE_DB=pulsegrid -e CLICKHOUSE_USER=pulsegrid -e CLICKHOUSE_PASSWORD=pulsegrid \
        -e CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1 --ulimit nofile=262144:262144 \
        -v "$PWD/deploy/clickhouse/init:/docker-entrypoint-initdb.d:ro" \
        clickhouse/clickhouse-server:26.12 >/dev/null
      wait_for "clickhouse schema" docker exec ci-clickhouse clickhouse-client -u pulsegrid --password pulsegrid \
        -q "DESCRIBE TABLE pulsegrid.device_metrics_5m_mv"
      ;;
    postgres)
      docker run --rm --network host -v "$PWD/deploy/postgres/migrations:/db/migrations:ro" \
        -e DATABASE_URL="$PG_URL" -e DBMATE_MIGRATIONS_DIR=/db/migrations -e DBMATE_NO_DUMP_SCHEMA=true \
        amacneil/dbmate --wait up
      docker run --rm --network host -v "$PWD/deploy/postgres/seed:/seed:ro" -e PGPASSWORD=pulsegrid \
        postgres:16-alpine psql -h localhost -p 15432 -U pulsegrid -d pulsegrid -v ON_ERROR_STOP=1 -q -f /seed/demo_seed.sql
      echo "postgres migrated and seeded"
      ;;
    *) echo "unknown service: $svc" >&2; exit 2 ;;
  esac
done

#!/usr/bin/env bash
# End-to-end PulseGrid demo and acceptance check.
#   1. stack healthy, engine produces clean (no-breach) runs on baseline traffic
#   2. inject +25% battery/wakeups on OS 18.2 + Phone16-Pro
#   3. wait for detection -> triage -> issue (dry-run markdown by default)
#   4. assert: slice-specific, planted commit ranked first, exactly one open ticket,
#      and later detections update it instead of filing again
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE="docker compose -f deploy/docker-compose.yml"
PLANTED=a3f9c2e17b4d8e6f0a1b2c3d4e5f60718293a4b5
TIMEOUT_MIN=${TIMEOUT_MIN:-60}

psql() { $COMPOSE exec -T postgres psql -U pulsegrid -d pulsegrid -tA -c "$1"; }
say()  { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
fail() { printf '\033[31mFAIL: %s\033[0m\n' "$*"; exit 1; }

say "Building pulsectl and starting the stack"
[[ "$(uname)" == "Darwin" ]] && { caffeinate -i -w $$ & }  # keep the Mac awake for the run
(cd go && go build -o ../bin/pulsectl ./cmd/pulsectl)
mkdir -p out/issues
$COMPOSE up -d --build >/dev/null
./bin/pulsectl fault clear >/dev/null 2>&1 || true

say "Waiting for a clean baseline engine run"
for _ in $(seq 1 60); do
  last=$(psql "SELECT breaches FROM engine_runs ORDER BY id DESC LIMIT 1" || true)
  [[ "$last" == "0" ]] && break
  sleep 10
done
[[ "$last" == "0" ]] || fail "no clean baseline run"
psql "SELECT 'baseline run: window_end=' || window_end || ' tests=' || tests || ' breaches=' || breaches FROM engine_runs ORDER BY id DESC LIMIT 1"

say "Injecting fault"
./bin/pulsectl fault add --os 18.2 --model Phone16-Pro --metric battery_drain_pct_hr,cpu_wakeups_min --mult 1.25
start=$(date +%s)

say "Waiting for detection and triage (up to ${TIMEOUT_MIN} min; needs the sealed window plus 2 consecutive breaches)"
# The fault moves battery, wakeups and (downstream) thermal state. Whichever confirms first opens the
# ticket; the others attach to it as co-symptoms. Regional and fleet-level echoes must not get tickets.
q="SELECT id FROM regressions WHERE status='open' AND parent_id IS NULL AND release_id=1
   AND slice = '{\"device_model\": \"Phone16-Pro\"}'::jsonb AND issue_url IS NOT NULL"
while :; do
  id=$(psql "$q")
  [[ -n "$id" ]] && break
  (( $(date +%s) - start > TIMEOUT_MIN * 60 )) && fail "no regression filed within ${TIMEOUT_MIN} min"
  printf '.'; sleep 30
done
printf '\n'
echo "detected after $(( ($(date +%s) - start) / 60 )) min"

say "Checking the triage result"
psql "SELECT 'ticket:       ' || metric || E'\nblast radius: ' || (blast_radius->>'classification')
      || E'\ntop suspect:  ' || (suspects->0->>'sha') || ' (' || (suspects->0->>'title') || E')\nmode:         '
      || triage_mode || E'\nissue:        ' || issue_url FROM regressions WHERE id = '$id'"
[[ "$(psql "SELECT blast_radius->>'classification' FROM regressions WHERE id='$id'")" == "slice-specific" ]] \
  || fail "expected slice-specific blast radius"
[[ "$(psql "SELECT suspects->0->>'sha' FROM regressions WHERE id='$id'")" == "$PLANTED" ]] \
  || fail "planted commit was not ranked first"
[[ "$(psql "SELECT blast_radius->'dimensions'->'region'->>'affected_share' FROM regressions WHERE id='$id'")" == "0.0" ]] \
  || fail "regions should be echoes of the model fault, not independently affected"

say "Checking attribution and idempotency over the next detections"
count=$(psql "SELECT detection_count FROM regressions WHERE id='$id'")
for _ in $(seq 1 24); do
  sleep 30
  now=$(psql "SELECT detection_count FROM regressions WHERE id='$id'")
  attached=$(psql "SELECT count(*) FROM regressions WHERE parent_id='$id'")
  (( now > count && attached >= 1 )) && break
done
(( now > count )) || fail "detection_count did not increase"
(( attached >= 1 )) || fail "no co-symptom attached to the ticket"
tickets=$(psql "SELECT count(*) FROM regressions WHERE status='open' AND parent_id IS NULL AND release_id=1")
[[ "$tickets" == "1" ]] || fail "expected exactly one open top-level ticket, found $tickets"
psql "SELECT 'attached: ' || string_agg(metric, ', ') FROM regressions WHERE parent_id='$id'"
echo "detection_count $count -> $now; open top-level tickets for release 1: $tickets"

say "Clearing fault"
./bin/pulsectl fault clear
printf '\n\033[32mPASS\033[0m  Evidence: http://localhost:8080/v1/regressions/%s/evidence\n' "$id"

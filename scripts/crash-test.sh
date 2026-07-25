#!/usr/bin/env bash
# M8 crash-recovery scenario (plan.md's Verification plan, item 6): brings up a fresh 10-replica
# stack with a short processing-visibility-timeout/reaper-interval (library defaults are 5m/1m -
# realistic, but too slow to observe in an interactive test run), starts a load test, `docker
# kill`s one ledger-service replica mid-flight, and confirms:
#   1. its relay_instance row goes stale (heartbeat stops advancing) and drops out of live-instance
#      calculations
#   2. no outbox_event row is left permanently stuck PROCESSING under its locked_by - the reaper
#      resets any it had claimed within processing-visibility-timeout + reaper-interval
#   3. the remaining 9 instances re-cover the full partition range [0, PARTITION_COUNT) disjointly
#   4. once the run settles, event counts still match exactly (nothing lost)
#
# Usage: scripts/crash-test.sh
# Env overrides: EXPECTED_INSTANCES (default 10), PARTITION_COUNT (default 64),
#                OPERATIONS (default 500, passed through to load-test.sh)
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

EXPECTED_INSTANCES="${EXPECTED_INSTANCES:-10}"
PARTITION_COUNT="${PARTITION_COUNT:-64}"
OPERATIONS="${OPERATIONS:-500}"
REMAINING_INSTANCES=$((EXPECTED_INSTANCES - 1))

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

psql_ledger() {
  docker compose exec -T postgres psql -U ledger -d ledger -tAc "$1" | tr -d '[:space:]'
}
psql_consumer() {
  docker compose exec -T postgres psql -U ledger -d ledger_consumer -tAc "$1" | tr -d '[:space:]'
}

OVERALL_STATUS=0

echo "== Bringing up a fresh stack with short processing-visibility-timeout/reaper-interval =="
docker compose down > /dev/null 2>&1
export PROCESSING_VISIBILITY_TIMEOUT=15s
export REAPER_INTERVAL=5s
docker compose up -d postgres kafka
i=0
until docker compose exec -T postgres pg_isready -U ledger > /dev/null 2>&1 || [ "$i" -ge 30 ]; do
  sleep 2; i=$((i + 1))
done
docker compose exec -T postgres psql -U ledger -d ledger -c "DROP SCHEMA public CASCADE; CREATE SCHEMA public;" > /dev/null
docker compose exec -T postgres psql -U ledger -d ledger_consumer -c "DROP SCHEMA public CASCADE; CREATE SCHEMA public;" > /dev/null
docker compose up -d --build kafka-init ledger-consumer nginx --scale "ledger-service=$EXPECTED_INSTANCES"

echo "Waiting for all $EXPECTED_INSTANCES instances to register..."
i=0
# Stderr suppressed here specifically: "relation relay_instance does not exist" is expected and
# harmless on the first few polls, before ledger-service's Flyway migration has run yet.
until [ "$(psql_ledger "SELECT count(*) FROM relay_instance;" 2>/dev/null)" = "$EXPECTED_INSTANCES" ] || [ "$i" -ge 60 ]; do
  sleep 2; i=$((i + 1))
done
if [ "$(psql_ledger "SELECT count(*) FROM relay_instance;" 2>/dev/null)" != "$EXPECTED_INSTANCES" ]; then
  echo "FAIL: not all $EXPECTED_INSTANCES instances registered before timeout - aborting"
  exit 1
fi
echo "All $EXPECTED_INSTANCES instances registered."
echo

echo "== Starting load test in the background (OPERATIONS=$OPERATIONS) =="
OPERATIONS="$OPERATIONS" ./scripts/load-test.sh > "$WORK_DIR/load-test.log" 2>&1 &
LOAD_TEST_PID=$!
sleep 3

echo "== Picking a victim instance and killing it =="
VICTIM_CID="$(docker compose ps -q ledger-service | head -n1)"
VICTIM_INFO="$(docker exec "$VICTIM_CID" wget -qO- http://localhost:8080/debug/partition)"
VICTIM_INSTANCE_ID="$(python3 -c "import sys,json;print(json.loads(sys.argv[1])['instanceId'])" "$VICTIM_INFO")"
echo "Victim container: $VICTIM_CID"
echo "Victim instance_id: $VICTIM_INSTANCE_ID (was serving: $VICTIM_INFO)"
docker kill "$VICTIM_CID" > /dev/null
echo "Killed."
echo

echo "== Waiting for the background load test to finish =="
wait "$LOAD_TEST_PID"
tail -8 "$WORK_DIR/load-test.log"
echo

echo "== Check 1: victim's relay_instance row goes stale =="
i=0
STALE=0
while [ "$i" -lt 30 ]; do
  LAST_HEARTBEAT_AGE=$(psql_ledger "SELECT EXTRACT(EPOCH FROM (now() - last_heartbeat_at)) FROM relay_instance WHERE instance_id = '$VICTIM_INSTANCE_ID';")
  if [ -n "$LAST_HEARTBEAT_AGE" ] && awk "BEGIN{exit !($LAST_HEARTBEAT_AGE > 15)}"; then
    STALE=1
    break
  fi
  sleep 2
  i=$((i + 1))
done
if [ "$STALE" -eq 1 ]; then
  echo "PASS: victim's relay_instance row is stale (last heartbeat ${LAST_HEARTBEAT_AGE}s ago, > 15s timeout) - row still present, just excluded from live-instance calculations"
else
  echo "FAIL: victim's relay_instance row never went stale within the wait window"
  OVERALL_STATUS=1
fi
echo

echo "== Check 2: no outbox_event row permanently stuck PROCESSING under the victim's locked_by =="
i=0
STUCK_COUNT=999
while [ "$i" -lt 30 ]; do
  STUCK_COUNT=$(psql_ledger "SELECT count(*) FROM outbox_event WHERE locked_by = '$VICTIM_INSTANCE_ID' AND status = 'PROCESSING';")
  if [ "$STUCK_COUNT" = "0" ]; then
    break
  fi
  sleep 2
  i=$((i + 1))
done
if [ "$STUCK_COUNT" = "0" ]; then
  echo "PASS: no outbox_event rows left PROCESSING under the victim's locked_by (reaper reset any it had claimed, or it had claimed none)"
else
  echo "FAIL: $STUCK_COUNT outbox_event row(s) still stuck PROCESSING under the victim's locked_by"
  OVERALL_STATUS=1
fi
echo

echo "== Check 3: remaining $REMAINING_INSTANCES instances re-cover the full partition range =="
PARTITION_JSON_FILE="$WORK_DIR/partitions.jsonl"
: > "$PARTITION_JSON_FILE"
for cid in $(docker compose ps -q ledger-service); do
  if [ "$cid" = "$VICTIM_CID" ]; then
    continue
  fi
  docker exec "$cid" wget -qO- http://localhost:8080/debug/partition >> "$PARTITION_JSON_FILE"
  echo >> "$PARTITION_JSON_FILE"
done

if python3 - "$PARTITION_JSON_FILE" "$REMAINING_INSTANCES" "$PARTITION_COUNT" <<'PYEOF'
import json, sys

path, expected_instances, partition_count = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
ranges = []
with open(path) as f:
    for line in f:
        line = line.strip()
        if not line:
            continue
        d = json.loads(line)
        if d.get("empty"):
            print(f"  instance {d['instanceId']}: EMPTY range (hasn't refreshed yet?)")
            continue
        ranges.append((d["start"], d["end"], d["instanceId"]))

ranges.sort()
ok = True
if len(ranges) != expected_instances:
    print(f"  problem: expected {expected_instances} non-empty ranges, got {len(ranges)}")
    ok = False
if ranges:
    if ranges[0][0] != 0:
        print(f"  problem: coverage does not start at 0 (starts at {ranges[0][0]})")
        ok = False
    if ranges[-1][1] != partition_count - 1:
        print(f"  problem: coverage does not end at {partition_count - 1} (ends at {ranges[-1][1]})")
        ok = False
    for i in range(1, len(ranges)):
        prev_end = ranges[i - 1][1]
        cur_start = ranges[i][0]
        if cur_start != prev_end + 1:
            print(f"  problem: gap or overlap between {ranges[i-1]} and {ranges[i]}")
            ok = False

for start, end, instance_id in ranges:
    print(f"  {instance_id}: [{start},{end}] ({end - start + 1} partitions)")

sys.exit(0 if ok else 1)
PYEOF
then
  echo "PASS: remaining $REMAINING_INSTANCES instances disjointly cover [0, $((PARTITION_COUNT - 1))]"
else
  echo "FAIL: remaining instances do not cleanly re-cover the partition range (see problems above -"
  echo "      note partition-refresh-interval is 10s, may just need more time than this script waited)"
  OVERALL_STATUS=1
fi
echo

echo "== Waiting for the outbox backlog to drain before the final count check =="
i=0
while :; do
  PENDING=$(curl -s "http://localhost:8080/actuator/health/outbox" | python3 -c "import sys,json;print(json.load(sys.stdin)['details']['pending'])" 2>/dev/null || echo "?")
  if [ "$PENDING" = "0" ]; then
    echo "Backlog drained (pending: 0)."
    break
  fi
  if [ "$i" -ge 30 ]; then
    echo "WARNING: backlog did not drain to 0 within the wait window (last pending: $PENDING) - continuing anyway."
    break
  fi
  sleep 2
  i=$((i + 1))
done
echo

echo "== Check 4: no lost events despite the crash =="
TXN_COUNT=$(psql_ledger "SELECT count(*) FROM account_transaction;")
PUBLISHED_COUNT=$(psql_ledger "SELECT count(*) FROM outbox_event WHERE status='PUBLISHED';")
RECEIVED_COUNT=$(psql_consumer "SELECT count(*) FROM received_event;")
echo "  account_transaction (ledger-service DB):        $TXN_COUNT"
echo "  outbox_event WHERE status='PUBLISHED':           $PUBLISHED_COUNT"
echo "  received_event (ledger-consumer DB):             $RECEIVED_COUNT"
if [ "$TXN_COUNT" = "$PUBLISHED_COUNT" ] && [ "$PUBLISHED_COUNT" = "$RECEIVED_COUNT" ]; then
  echo "PASS: all three counts match ($TXN_COUNT) - no events lost despite killing an instance mid-run"
else
  echo "FAIL: counts do not match - see above"
  OVERALL_STATUS=1
fi
echo

echo "======================================"
if [ "$OVERALL_STATUS" -eq 0 ]; then
  echo "OVERALL: PASS"
else
  echo "OVERALL: FAIL (see FAIL lines above)"
fi
echo "======================================"

exit $OVERALL_STATUS

#!/usr/bin/env bash
# Runs the verification checks from plan.md's "Verification plan" section against a running
# docker-compose stack (expects postgres/kafka/kafka-init/ledger-consumer/nginx up, and
# ledger-service scaled to EXPECTED_INSTANCES - see PROGRESS.md M6). Intended to run after
# scripts/load-test.sh.
#
# Usage: scripts/verify.sh
# Env overrides: BASE_URL (default http://localhost:8080, ledger-service via nginx),
#                CONSUMER_URL (default http://localhost:8081), EXPECTED_INSTANCES (default 10),
#                PARTITION_COUNT (default 64)
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR/.."

BASE_URL="${BASE_URL:-http://localhost:8080}"
CONSUMER_URL="${CONSUMER_URL:-http://localhost:8081}"
EXPECTED_INSTANCES="${EXPECTED_INSTANCES:-10}"
PARTITION_COUNT="${PARTITION_COUNT:-64}"

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

psql_ledger() {
  docker compose exec -T postgres psql -U ledger -d ledger -tAc "$1" | tr -d '[:space:]'
}
psql_consumer() {
  docker compose exec -T postgres psql -U ledger -d ledger_consumer -tAc "$1" | tr -d '[:space:]'
}

OVERALL_STATUS=0

echo "== Waiting for outbox backlog to drain (polling $BASE_URL/actuator/health/outbox) =="
MAX_WAIT=120
WAITED=0
while :; do
  PENDING=$(curl -s "$BASE_URL/actuator/health/outbox" | python3 -c "import sys,json;print(json.load(sys.stdin)['details']['pending'])" 2>/dev/null || echo "?")
  if [ "$PENDING" = "0" ]; then
    echo "Backlog drained (pending: 0) after ${WAITED}s."
    break
  fi
  if [ "$WAITED" -ge "$MAX_WAIT" ]; then
    echo "WARNING: backlog did not drain to 0 within ${MAX_WAIT}s (last pending: $PENDING) - continuing anyway."
    break
  fi
  sleep 3
  WAITED=$((WAITED + 3))
done
echo

echo "== Check 1: Instance registration =="
INSTANCE_COUNT=$(psql_ledger "SELECT count(*) FROM relay_instance;")
if [ "$INSTANCE_COUNT" = "$EXPECTED_INSTANCES" ]; then
  echo "PASS: relay_instance has exactly $EXPECTED_INSTANCES rows"
else
  echo "FAIL: relay_instance has $INSTANCE_COUNT rows, expected $EXPECTED_INSTANCES"
  OVERALL_STATUS=1
fi
echo

echo "== Check 2: Partition disjointness (queried per-container, not through nginx) =="
PARTITION_JSON_FILE="$WORK_DIR/partitions.jsonl"
: > "$PARTITION_JSON_FILE"
for cid in $(docker compose ps -q ledger-service); do
  docker exec "$cid" wget -qO- http://localhost:8080/debug/partition >> "$PARTITION_JSON_FILE"
  echo >> "$PARTITION_JSON_FILE"
done

if python3 - "$PARTITION_JSON_FILE" "$EXPECTED_INSTANCES" "$PARTITION_COUNT" <<'PYEOF'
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
            print(f"  instance {d['instanceId']}: EMPTY range")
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
  echo "PASS: partition ranges disjoint and cover [0, $((PARTITION_COUNT - 1))]"
else
  echo "FAIL: partition disjointness check failed (see problems above)"
  OVERALL_STATUS=1
fi
echo

echo "== Check 3: No lost events =="
TXN_COUNT=$(psql_ledger "SELECT count(*) FROM account_transaction;")
PUBLISHED_COUNT=$(psql_ledger "SELECT count(*) FROM outbox_event WHERE status='PUBLISHED';")
RECEIVED_COUNT=$(psql_consumer "SELECT count(*) FROM received_event;")

echo "  account_transaction (ledger-service DB):        $TXN_COUNT"
echo "  outbox_event WHERE status='PUBLISHED':           $PUBLISHED_COUNT"
echo "  received_event (ledger-consumer DB):             $RECEIVED_COUNT"

if [ "$TXN_COUNT" = "$PUBLISHED_COUNT" ] && [ "$PUBLISHED_COUNT" = "$RECEIVED_COUNT" ]; then
  echo "PASS: all three counts match ($TXN_COUNT)"
else
  echo "FAIL: counts do not match - see above"
  OVERALL_STATUS=1
fi
echo

echo "== Check 4: No double-processing =="
RETRIED_COUNT=$(psql_ledger "SELECT count(*) FROM outbox_event WHERE attempts > 0;")
DEDUPE_REJECTIONS=$(docker compose logs ledger-consumer 2>/dev/null | grep -c "Duplicate delivery" || true)

echo "  outbox_event rows retried at least once (attempts > 0): $RETRIED_COUNT"
echo "  ledger-consumer logged dedupe rejections (duplicate Kafka delivery of an"
echo "  already-recorded outbox_event_id - expected occasionally non-zero from"
echo "  Kafka's own at-least-once redelivery, harmless as long as check 3 above passed): $DEDUPE_REJECTIONS"

if [ "$RECEIVED_COUNT" -gt "$PUBLISHED_COUNT" ] 2>/dev/null; then
  echo "FAIL: received_event ($RECEIVED_COUNT) > outbox_event PUBLISHED ($PUBLISHED_COUNT) -"
  echo "      a duplicate slipped past the consumer's unique constraint"
  OVERALL_STATUS=1
else
  echo "PASS: no evidence of double-processing"
fi
echo

echo "== Check 5: Ordering (informational - demonstrates the documented ordering trade-off, not a pass/fail gate) =="
curl -s "$CONSUMER_URL/verification/summary" > "$WORK_DIR/summary.json"
python3 - "$WORK_DIR/summary.json" <<'PYEOF'
import json, sys

with open(sys.argv[1]) as f:
    d = json.load(f)

total = d["totalReceived"]
accounts = d["distinctAccounts"]
out_of_order = d["accountsOutOfOrder"]
print(f"  totalReceived={total} distinctAccounts={accounts} accountsOutOfOrder={out_of_order}")
if out_of_order > 0:
    print("  INFO: some accounts saw out-of-order sequence_numbers - expected by design when a")
    print("        transport (Kafka, keyed by accountId) is used without consumer-side reordering;")
    print("        this is the library's documented ordering trade-off, not a bug.")
else:
    print("  INFO: all accounts were strictly in order this run (not guaranteed - see M7 notes).")
PYEOF
echo

echo "======================================"
if [ "$OVERALL_STATUS" -eq 0 ]; then
  echo "OVERALL: PASS (checks 1-4; check 5 is informational only)"
else
  echo "OVERALL: FAIL (see FAIL lines above)"
fi
echo "======================================"

exit $OVERALL_STATUS

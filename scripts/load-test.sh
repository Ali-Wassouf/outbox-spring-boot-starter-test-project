#!/usr/bin/env bash
# Concurrent load test against ledger-service (through nginx, matching plan.md's verification
# plan). Creates a small pool of accounts, seeds each with a starting balance, then fires a large
# number of concurrent mixed deposit/withdraw/transfer operations at them via `xargs -P` -
# deliberately a small pool relative to the operation count, to create real contention on both the
# ledger's own row-locking (AccountRepository.findByIdForUpdate) and the outbox's claim-locking
# across however many ledger-service instances are live.
#
# Usage: scripts/load-test.sh
# Env overrides: BASE_URL (default http://localhost:8080), ACCOUNTS (default 50),
#                OPERATIONS (default 2000), CONCURRENCY (default 20)
set -uo pipefail
# set -e is deliberately omitted: individual curl failures (e.g. 409 insufficient funds from a
# random withdraw hitting a depleted account under contention) are expected, not a reason to abort.

BASE_URL="${BASE_URL:-http://localhost:8080}"
ACCOUNTS="${ACCOUNTS:-50}"
OPERATIONS="${OPERATIONS:-2000}"
CONCURRENCY="${CONCURRENCY:-20}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

echo "== Creating $ACCOUNTS accounts against $BASE_URL =="
: > "$WORK_DIR/account_ids.txt"
for i in $(seq 1 "$ACCOUNTS"); do
  id=$(curl -s -X POST "$BASE_URL/accounts" -H 'Content-Type: application/json' \
       -d "{\"ownerName\":\"LoadTest-$i\"}" | python3 -c "import sys,json;print(json.load(sys.stdin)['id'])")
  if [ -z "$id" ]; then
    echo "error: failed to create account $i - is $BASE_URL reachable?" >&2
    exit 1
  fi
  echo "$id" >> "$WORK_DIR/account_ids.txt"
done
echo "Created $(wc -l < "$WORK_DIR/account_ids.txt" | tr -d ' ') accounts."

echo "== Seeding each account with an initial deposit =="
while IFS= read -r id; do
  curl -s -o /dev/null -X POST "$BASE_URL/accounts/$id/deposit" -H 'Content-Type: application/json' \
       -d '{"amountCents":1000000}'
done < "$WORK_DIR/account_ids.txt"

ACCOUNT_IDS=()
while IFS= read -r id; do
  ACCOUNT_IDS+=("$id")
done < "$WORK_DIR/account_ids.txt"
ACCOUNT_COUNT=${#ACCOUNT_IDS[@]}

echo "== Generating $OPERATIONS mixed deposit/withdraw/transfer operations =="
: > "$WORK_DIR/jobs.txt"
for i in $(seq 1 "$OPERATIONS"); do
  op=$((RANDOM % 3))
  from_idx=$((RANDOM % ACCOUNT_COUNT))
  from_id="${ACCOUNT_IDS[$from_idx]}"
  amount=$(( (RANDOM % 500 + 1) * 100 ))

  case $op in
    0)
      echo "deposit $from_id - $amount" >> "$WORK_DIR/jobs.txt"
      ;;
    1)
      echo "withdraw $from_id - $amount" >> "$WORK_DIR/jobs.txt"
      ;;
    2)
      to_idx=$((RANDOM % ACCOUNT_COUNT))
      while [ "$to_idx" -eq "$from_idx" ]; do
        to_idx=$((RANDOM % ACCOUNT_COUNT))
      done
      to_id="${ACCOUNT_IDS[$to_idx]}"
      echo "transfer $from_id $to_id $amount" >> "$WORK_DIR/jobs.txt"
      ;;
  esac
done

echo "== Firing $OPERATIONS operations at concurrency $CONCURRENCY =="
START=$(date +%s)
# Each job line is "OP FROM_ID TO_ID AMOUNT" (plain whitespace fields, no embedded quoting) -
# xargs -L 1 appends them as positional args to the helper script per invocation.
xargs -P "$CONCURRENCY" -L 1 "$SCRIPT_DIR/_load_test_op.sh" "$BASE_URL" < "$WORK_DIR/jobs.txt" > "$WORK_DIR/results.txt"
END=$(date +%s)

echo "Done in $((END - START))s."
echo
echo "== HTTP status code breakdown =="
sort "$WORK_DIR/results.txt" | uniq -c | sort -rn
echo
echo "(Non-2xx codes are expected here - e.g. 409 insufficient funds from random operations"
echo " hitting a depleted account under contention on a small account pool.)"
echo
echo "Load test complete. Run scripts/verify.sh next (after the pending backlog drains)."

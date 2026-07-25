#!/usr/bin/env bash
# Internal helper for load-test.sh - runs exactly one operation. Invoked via `xargs -L 1` with
# plain whitespace-separated fields (not `xargs -I` with embedded quoted command strings): BSD
# xargs (macOS's default, different from GNU xargs) tries to interpret shell quoting *within*
# input lines under -I and chokes on the quotes a curl command naturally needs, corrupting output
# silently. Plain field-splitting via -L avoids that entirely - safe here since UUIDs and integer
# amounts never contain whitespace or shell metacharacters.
#
# Args: BASE_URL OP FROM_ID TO_ID AMOUNT   (TO_ID is "-" for deposit/withdraw, unused)
set -uo pipefail

BASE_URL="$1"
OP="$2"
FROM_ID="$3"
TO_ID="$4"
AMOUNT="$5"

case "$OP" in
  deposit)
    curl -s -o /dev/null -w '%{http_code}\n' -X POST "$BASE_URL/accounts/$FROM_ID/deposit" \
      -H 'Content-Type: application/json' -d "{\"amountCents\":$AMOUNT}"
    ;;
  withdraw)
    curl -s -o /dev/null -w '%{http_code}\n' -X POST "$BASE_URL/accounts/$FROM_ID/withdraw" \
      -H 'Content-Type: application/json' -d "{\"amountCents\":$AMOUNT}"
    ;;
  transfer)
    curl -s -o /dev/null -w '%{http_code}\n' -X POST "$BASE_URL/accounts/transfer" \
      -H 'Content-Type: application/json' \
      -d "{\"fromAccountId\":\"$FROM_ID\",\"toAccountId\":\"$TO_ID\",\"amountCents\":$AMOUNT}"
    ;;
  *)
    echo "unknown op: $OP" >&2
    exit 1
    ;;
esac

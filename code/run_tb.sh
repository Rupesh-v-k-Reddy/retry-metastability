#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"
OUT="${OUT:-../data/tb.jsonl}"

run_with_timeout() {
  if command -v timeout >/dev/null 2>&1; then
    timeout 200 "$@"
  elif command -v gtimeout >/dev/null 2>&1; then
    gtimeout 200 "$@"
  else
    "$@"
  fi
}

for rep in 1 2 3; do
  for pol in "Full jitter" "Retry budget" "No retries" "Budget + drop expired" "Client-only retries"; do
    run_with_timeout python3 testbed.py experiment --policy "$pol" --rep "$rep" --out "$OUT"
    pkill -9 -f "testbed.py (leaf|mid)" || true
    sleep 1
  done
done
echo ALLDONE

#!/usr/bin/env bash
# Run ramp, steady, and spike load profiles against a running Cognitive Memory API.
# Usage: LOAD_URL=http://127.0.0.1:8000 LOAD_KEYS_FILE=/tmp/keys.json bash tests/load/run_profiles.sh
set -euo pipefail

URL="${LOAD_URL:-http://127.0.0.1:8000}"
KEYS="${LOAD_KEYS_FILE:?LOAD_KEYS_FILE must be set}"
OUT_DIR="${LOAD_OUT_DIR:-tests/load/results}"
mkdir -p "$OUT_DIR"

for profile in ramp steady spike; do
  echo "=== Running profile: $profile ==="
  python -m tests.load.run_benchmark \
    --mode "$profile" --duration "${LOAD_DURATION_SECONDS:-180}" --workers "${LOAD_WORKERS:-8}" \
    --url "$URL" --keys-file "$KEYS" \
    --out "$OUT_DIR/${profile}.json"
done
echo "Saved ramp/steady/spike reports to $OUT_DIR/"

#!/usr/bin/env bash
# Production-mode smoke test against cognitive-memory-engine:runtime.
# Verifies fail-fast startup validation, disabled /docs & /openapi.json,
# token-gated /metrics, security headers, and 413 body-size limit.
set -euo pipefail

IMAGE="${1:-cognitive-memory-engine:runtime}"
PEPPER="$(openssl rand -hex 24)"
API_KEY="$(openssl rand -hex 24)"
METRICS_TOKEN="$(openssl rand -hex 24)"

if [ -n "${GITHUB_ACTIONS:-}" ]; then
  echo "::add-mask::$PEPPER"
  echo "::add-mask::$API_KEY"
  echo "::add-mask::$METRICS_TOKEN"
fi

fail_fast_case() {
  local label="$1"
  local expected_msg="$2"
  shift 2
  echo "Checking fail-fast: $label..."
  set +e
  OUT="$(docker run --rm "$@" "$IMAGE" 2>&1)"
  RC=$?
  set -e
  if [ "$RC" -eq 0 ]; then
    echo "ERROR: expected non-zero exit for '$label', got 0"
    exit 1
  fi
  if ! echo "$OUT" | grep -qi "$expected_msg"; then
    echo "ERROR: expected message containing '$expected_msg' for '$label', got:"
    echo "$OUT"
    exit 1
  fi
  echo "OK: failed fast ($RC) with message matching '$expected_msg'"
}

# Validate each required secret / guard in MEMORY_ENV=production
fail_fast_case "missing MEMORY_KEY_PEPPER" "MEMORY_KEY_PEPPER" \
  -e MEMORY_ENV=production \
  -e MEMORY_API_KEYS="$API_KEY" \
  -e MEMORY_METRICS_TOKEN="$METRICS_TOKEN" \
  -e MEMORY_INDEXING_ENABLED=false \
  -e MEMORY_WARM_EMBEDDINGS_ON_STARTUP=false

fail_fast_case "missing MEMORY_API_KEYS" "MEMORY_API_KEYS" \
  -e MEMORY_ENV=production \
  -e MEMORY_KEY_PEPPER="$PEPPER" \
  -e MEMORY_METRICS_TOKEN="$METRICS_TOKEN" \
  -e MEMORY_INDEXING_ENABLED=false \
  -e MEMORY_WARM_EMBEDDINGS_ON_STARTUP=false

fail_fast_case "weak MEMORY_METRICS_TOKEN" "MEMORY_METRICS_TOKEN" \
  -e MEMORY_ENV=production \
  -e MEMORY_KEY_PEPPER="$PEPPER" \
  -e MEMORY_API_KEYS="$API_KEY" \
  -e MEMORY_METRICS_TOKEN="short" \
  -e MEMORY_INDEXING_ENABLED=false \
  -e MEMORY_WARM_EMBEDDINGS_ON_STARTUP=false

fail_fast_case "multi-worker WEB_CONCURRENCY=2" "single API process" \
  -e MEMORY_ENV=production \
  -e MEMORY_KEY_PEPPER="$PEPPER" \
  -e MEMORY_API_KEYS="$API_KEY" \
  -e MEMORY_METRICS_TOKEN="$METRICS_TOKEN" \
  -e WEB_CONCURRENCY=2 \
  -e MEMORY_INDEXING_ENABLED=false \
  -e MEMORY_WARM_EMBEDDINGS_ON_STARTUP=false

echo "Starting production container with all required secrets..."
cleanup() {
  docker rm -f cme-prod-smoke >/dev/null 2>&1 || true
  docker volume rm cme-prod-smoke-data >/dev/null 2>&1 || true
}
trap cleanup EXIT
docker volume create cme-prod-smoke-data >/dev/null
docker run -d --name cme-prod-smoke \
  --read-only --tmpfs /tmp \
  -v cme-prod-smoke-data:/app/.memory_data \
  -p 127.0.0.1:8001:8000 \
  -e MEMORY_ENV=production \
  -e MEMORY_KEY_PEPPER="$PEPPER" \
  -e MEMORY_API_KEYS="$API_KEY" \
  -e MEMORY_METRICS_TOKEN="$METRICS_TOKEN" \
  -e MEMORY_INDEXING_ENABLED=false \
  "$IMAGE"

READY=0
for i in $(seq 1 60); do
  if curl -sf http://127.0.0.1:8001/ready >/dev/null 2>&1; then
    echo "OK: production /ready returned 200 (attempt $i)"
    READY=1
    break
  fi
  sleep 1
done
if [ "$READY" != "1" ]; then
  echo "ERROR: production container failed to become ready:"
  docker logs cme-prod-smoke
  exit 1
fi

echo "Checking /docs and /openapi.json are NOT served..."
DOCS_CODE="$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8001/docs)"
OAS_CODE="$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8001/openapi.json)"
[ "$DOCS_CODE" = "404" ] || { echo "ERROR: /docs returned $DOCS_CODE"; exit 1; }
[ "$OAS_CODE" = "404" ] || { echo "ERROR: /openapi.json returned $OAS_CODE"; exit 1; }
echo "OK: /docs=404, /openapi.json=404"

echo "Checking /metrics requires token..."
M_UNAUTH="$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8001/metrics)"
[ "$M_UNAUTH" = "401" ] || [ "$M_UNAUTH" = "403" ] || { echo "ERROR: unauth /metrics returned $M_UNAUTH"; exit 1; }
M_AUTH="$(curl -s -o /dev/null -w '%{http_code}' -H "X-Metrics-Token: $METRICS_TOKEN" http://127.0.0.1:8001/metrics)"
[ "$M_AUTH" = "200" ] || { echo "ERROR: auth /metrics returned $M_AUTH"; exit 1; }
echo "OK: /metrics rejected unauth ($M_UNAUTH) and accepted token (200)"

echo "Checking security headers..."
HEADERS="$(curl -sI http://127.0.0.1:8001/health)"
echo "$HEADERS" | grep -qi "x-content-type-options: nosniff" || { echo "Missing x-content-type-options"; exit 1; }
echo "$HEADERS" | grep -qi "x-frame-options: DENY" || { echo "Missing x-frame-options"; exit 1; }
echo "OK: security headers present"

echo "Checking body size limit returns 413..."
python3 -c "print('{\"content\":\"' + 'a' * (2 * 1024 * 1024) + '\",\"source\":\"smoke\",\"scope\":\"user\"}')" > /tmp/big_body.json
BIG_CODE="$(curl -s -o /dev/null -w '%{http_code}' \
  -X POST http://127.0.0.1:8001/v1/memories \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $API_KEY" \
  --data-binary @/tmp/big_body.json)"
rm -f /tmp/big_body.json
[ "$BIG_CODE" = "413" ] || { echo "ERROR: oversized body returned $BIG_CODE (expected 413)"; exit 1; }
echo "OK: oversized body returned 413"

echo "=== Production-mode smoke PASSED ==="

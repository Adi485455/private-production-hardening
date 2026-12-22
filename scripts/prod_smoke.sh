#!/usr/bin/env bash
# Production-mode smoke test against cognitive-memory-engine:runtime.
# Runs ALL checks (never aborts on the first failure), prints PASS/FAIL for each,
# and exits non-zero at the end listing every failed check.
set -uo pipefail

IMAGE="${1:-cognitive-memory-engine:runtime}"
PEPPER="$(openssl rand -hex 24)"
API_KEY="$(openssl rand -hex 24)"
METRICS_TOKEN="$(openssl rand -hex 24)"

if [ -n "${GITHUB_ACTIONS:-}" ]; then
  echo "::add-mask::$PEPPER"
  echo "::add-mask::$API_KEY"
  echo "::add-mask::$METRICS_TOKEN"
fi

FAILURES=()
record_pass() { echo "PASS: $1"; }
record_fail() { echo "FAIL: $1 — $2"; FAILURES+=("$1"); }

fail_fast_case() {
  local label="$1"
  local expected_msg="$2"
  shift 2
  local out rc
  out="$(docker run --rm "$@" "$IMAGE" 2>&1)"
  rc=$?
  if [ "$rc" -eq 0 ]; then
    record_fail "fail-fast: $label" "expected non-zero exit, got 0 (logs: $(echo "$out" | tail -n 5 | tr '\n' ' '))"
    return
  fi
  if ! echo "$out" | grep -qi "$expected_msg"; then
    record_fail "fail-fast: $label" "exit=$rc but missing message '$expected_msg' (logs: $(echo "$out" | tail -n 5 | tr '\n' ' '))"
    return
  fi
  record_pass "fail-fast: $label (exit=$rc, matched '$expected_msg')"
}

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
  "$IMAGE" >/dev/null

READY=0
for i in $(seq 1 60); do
  if curl -sf http://127.0.0.1:8001/ready >/dev/null 2>&1; then
    record_pass "production boot /ready (attempt $i)"
    READY=1
    break
  fi
  sleep 1
done

if [ "$READY" != "1" ]; then
  record_fail "production boot /ready" "did not become ready within 60s"
  docker logs cme-prod-smoke || true
else
  DOCS_CODE="$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8001/docs)"
  [ "$DOCS_CODE" = "404" ] && record_pass "/docs disabled (404)" || record_fail "/docs disabled" "got HTTP $DOCS_CODE"

  OAS_CODE="$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8001/openapi.json)"
  [ "$OAS_CODE" = "404" ] && record_pass "/openapi.json disabled (404)" || record_fail "/openapi.json disabled" "got HTTP $OAS_CODE"

  M_UNAUTH="$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8001/metrics)"
  if [ "$M_UNAUTH" = "401" ] || [ "$M_UNAUTH" = "403" ]; then
    record_pass "/metrics rejects unauthenticated ($M_UNAUTH)"
  else
    record_fail "/metrics rejects unauthenticated" "got HTTP $M_UNAUTH"
  fi

  M_AUTH="$(curl -s -o /dev/null -w '%{http_code}' -H "X-Metrics-Token: $METRICS_TOKEN" http://127.0.0.1:8001/metrics)"
  [ "$M_AUTH" = "200" ] && record_pass "/metrics accepts X-Metrics-Token (200)" || record_fail "/metrics accepts X-Metrics-Token" "got HTTP $M_AUTH"

  HEADERS="$(curl -sI http://127.0.0.1:8001/health)"
  if echo "$HEADERS" | grep -qi "x-content-type-options: nosniff" && echo "$HEADERS" | grep -qi "x-frame-options: DENY"; then
    record_pass "security headers present (nosniff, DENY)"
  else
    record_fail "security headers present" "missing nosniff or DENY"
  fi

  python3 -c "print('{\"content\":\"' + 'a' * (2 * 1024 * 1024) + '\",\"source\":\"smoke\",\"scope\":\"user\"}')" > /tmp/big_body.json
  BIG_CODE="$(curl -s -o /dev/null -w '%{http_code}' \
    -X POST http://127.0.0.1:8001/v1/memories \
    -H "Content-Type: application/json" \
    -H "X-API-Key: $API_KEY" \
    --data-binary @/tmp/big_body.json)"
  rm -f /tmp/big_body.json
  [ "$BIG_CODE" = "413" ] && record_pass "oversized body rejected (413)" || record_fail "oversized body rejected" "got HTTP $BIG_CODE"
fi

echo "=== Production-mode smoke summary ==="
if [ "${#FAILURES[@]}" -gt 0 ]; then
  echo "FAILED (${#FAILURES[@]}):"
  for f in "${FAILURES[@]}"; do
    echo "  - $f"
  done
  exit 1
fi
echo "ALL CHECKS PASSED"

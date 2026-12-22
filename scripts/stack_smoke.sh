#!/usr/bin/env bash
# Live stack smoke test for docker compose (api, qdrant, falkordb, prometheus, grafana).
# Requires SMOKE_API_KEY and SMOKE_METRICS_TOKEN in environment.
set -euo pipefail

: "${SMOKE_API_KEY:?SMOKE_API_KEY must be set}"
: "${SMOKE_METRICS_TOKEN:?SMOKE_METRICS_TOKEN must be set}"

COMPOSE=(docker compose -f compose.yaml -f compose.ci-test.yaml)
API_URL="http://127.0.0.1:8000"
PROM_URL="http://127.0.0.1:9090"

dump_logs() {
  echo "=== compose stack smoke FAILED — dumping logs ==="
  "${COMPOSE[@]}" logs --no-color --tail=120 || true
}
trap dump_logs ERR

echo "1. Waiting for /ready..."
READY=0
for i in $(seq 1 90); do
  if curl -sf "${API_URL}/ready" >/dev/null 2>&1; then
    echo "OK: /ready returned 200 (attempt $i)"
    READY=1
    break
  fi
  sleep 2
done
[ "$READY" = "1" ]

echo "2. Ingesting memories..."
for idx in 1 2 3; do
  STATUS="$(curl -s -o /tmp/ingest.json -w "%{http_code}" \
    -X POST "${API_URL}/v1/memories" \
    -H "Content-Type: application/json" \
    -H "X-API-Key: ${SMOKE_API_KEY}" \
    -d "{\"content\":\"Stack smoke memory ${idx}: user likes Rust and distributed systems\",\"source\":\"stack-smoke\",\"scope\":\"user\"}")"
  [ "$STATUS" = "201" ] || { echo "Ingest failed HTTP $STATUS"; cat /tmp/ingest.json; exit 1; }
done
sleep 5 # allow index sync worker to flush to Qdrant + FalkorDB

echo "3. Retrieving (expect retrieval_mode=hybrid)..."
RET_HYBRID="$(curl -sf -X POST "${API_URL}/v1/memories/retrieve" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: ${SMOKE_API_KEY}" \
  -d '{"query":"Rust distributed systems","scope":"user","limit":5}')"
echo "$RET_HYBRID" | python3 -c "
import json, sys
d = json.load(sys.stdin)
print('retrieval_mode:', d.get('retrieval_mode'), 'degraded_reasons:', d.get('degraded_reasons'))
assert d.get('retrieval_mode') == 'hybrid', d
"

echo "4. Checking POST /v1/chat without external LLM key (expect clean 503, no crash)..."
CHAT_STATUS="$(curl -s -o /tmp/chat.json -w "%{http_code}" \
  -X POST "${API_URL}/v1/chat" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: ${SMOKE_API_KEY}" \
  -d '{"message":"What language do I like?","scope":"user"}')"
echo "chat HTTP status: $CHAT_STATUS"
[ "$CHAT_STATUS" = "200" ] || [ "$CHAT_STATUS" = "503" ]

echo "5. Stopping Qdrant to verify graceful degradation..."
"${COMPOSE[@]}" stop qdrant

for n in 1 2 3 4; do
  RET_DEG="$(curl -sf -X POST "${API_URL}/v1/memories/retrieve" \
    -H "Content-Type: application/json" \
    -H "X-API-Key: ${SMOKE_API_KEY}" \
    -d '{"query":"Rust distributed systems","scope":"user","limit":5}')"
  if [ "$n" = "1" ]; then
    echo "$RET_DEG" | python3 -c "
import json, sys
d = json.load(sys.stdin)
print('degraded retrieval_mode:', d.get('retrieval_mode'), 'reasons:', d.get('degraded_reasons'))
assert d.get('retrieval_mode') != 'hybrid', d
assert d.get('degraded_reasons'), f'Expected non-empty degraded_reasons: {d}'
"
  fi
  sleep 2
done

echo "6. Querying Prometheus for retrieval_degraded_total > 0..."
DEG_OK=0
for i in $(seq 1 24); do
  VAL="$(curl -sf -G "${PROM_URL}/api/v1/query" --data-urlencode 'query=sum(retrieval_degraded_total)' | python3 -c "
import json, sys
r = json.load(sys.stdin).get('data', {}).get('result', [])
print(r[0]['value'][1] if r else '0')
")"
  if python3 -c "import sys; sys.exit(0 if float('${VAL}') > 0 else 1)"; then
    echo "OK: retrieval_degraded_total=${VAL} (attempt $i)"
    DEG_OK=1
    break
  fi
  sleep 3
done
[ "$DEG_OK" = "1" ]

echo "7. Waiting for RetrievalModeDegraded alert to fire..."
FIRED=0
for i in $(seq 1 30); do
  if curl -sf "${PROM_URL}/api/v1/alerts" | python3 -c "
import json, sys
alerts = json.load(sys.stdin).get('data', {}).get('alerts', [])
firing = [a for a in alerts if a.get('labels', {}).get('alertname') == 'RetrievalModeDegraded' and a.get('state') == 'firing']
sys.exit(0 if firing else 1)
"; then
    echo "OK: RetrievalModeDegraded is FIRING (attempt $i)"
    FIRED=1
    break
  fi
  sleep 3
done
[ "$FIRED" = "1" ]

echo "8. Restarting Qdrant and verifying recovery to hybrid + alert resolution..."
"${COMPOSE[@]}" start qdrant
RECOVERED=0
for i in $(seq 1 30); do
  RET_REC="$(curl -sf -X POST "${API_URL}/v1/memories/retrieve" \
    -H "Content-Type: application/json" \
    -H "X-API-Key: ${SMOKE_API_KEY}" \
    -d '{"query":"Rust distributed systems","scope":"user","limit":5}' || true)"
  if echo "$RET_REC" | python3 -c "
import json, sys
d = json.load(sys.stdin)
sys.exit(0 if d.get('retrieval_mode') == 'hybrid' else 1)
" 2>/dev/null; then
    echo "OK: recovered to hybrid (attempt $i)"
    RECOVERED=1
    break
  fi
  sleep 3
done
[ "$RECOVERED" = "1" ]

# Keep sending batches of healthy hybrid retrievals so the 10m rate window drops below 0.25
RESOLVED=0
for i in $(seq 1 30); do
  for _ in 1 2 3 4 5; do
    curl -sf -X POST "${API_URL}/v1/memories/retrieve" \
      -H "Content-Type: application/json" \
      -H "X-API-Key: ${SMOKE_API_KEY}" \
      -d '{"query":"Rust distributed systems","scope":"user","limit":5}' >/dev/null || true
  done
  if curl -sf "${PROM_URL}/api/v1/alerts" | python3 -c "
import json, sys
alerts = json.load(sys.stdin).get('data', {}).get('alerts', [])
firing = [a for a in alerts if a.get('labels', {}).get('alertname') == 'RetrievalModeDegraded' and a.get('state') == 'firing']
sys.exit(0 if not firing else 1)
"; then
    echo "OK: RetrievalModeDegraded RESOLVED (attempt $i)"
    RESOLVED=1
    break
  fi
  sleep 3
done
[ "$RESOLVED" = "1" ]

echo "=== Live compose stack smoke PASSED ==="

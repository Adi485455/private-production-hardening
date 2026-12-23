# Phase 6 Load & Scale Harness

Traffic mix: **60% retrieve**, **30% ingest**, **10% chat** (stub/unconfigured LLM returns clean `503`).

## 1. Bulk Seed (10k / 100k / 1M memories)

```bash
python -m tests.load.seed --data-dir .memory_data --total-memories 10000 --tenants 20 --keys-out /tmp/load_keys.json
python -m tests.load.seed --data-dir .memory_data --total-memories 100000 --tenants 50 --keys-out /tmp/load_keys.json
python -m tests.load.seed --data-dir .memory_data --total-memories 1000000 --tenants 50 --keys-out /tmp/load_keys.json
```

## 2. Locust (against live Compose stack)

```bash
LOAD_KEYS_FILE=/tmp/load_keys.json locust -f tests/load/locustfile.py \
  --host http://127.0.0.1:8000 --headless -u 50 -r 5 -t 60m
```

## 3. Zero-Dependency Runner (embedded or live HTTP)

```bash
# Embedded CI PR smoke (60s):
python -m tests.load.run_benchmark --mode smoke --duration 60 --workers 4 \
  --seed-memories 2000 --tenants 10 --max-error-rate 0.01 --max-p95-ms 500

# Live Compose stack steady / ramp / spike / 60m soak:
python -m tests.load.run_benchmark --mode steady --duration 300 --workers 16 \
  --url http://127.0.0.1:8000 --keys-file /tmp/load_keys.json --out tests/load/results/steady.json
```

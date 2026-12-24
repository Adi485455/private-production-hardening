# Service Level Objectives (SLOs) — Phase 6

**Assumed single-node profile:** Docker Compose on one VM (`4 vCPU / 16 GB RAM`), ~50 tenants, up to ~100k memories per tenant over year 1, mixed traffic (`60%` retrieve, `30%` ingest, `10%` chat with stub LLM).

> **Honest measurement rule:** Every number below comes from an actual run recorded in this repo. Anything not yet measured on the target hardware/stack is marked **`unmeasured`**.

## Measured Results (Local Mac — `macOS-27.3-arm64`, 8 cores, Python `3.14.8`)

### A. Real Hybrid Stack (Embedded Qdrant + Embedded Graph + Real `all-MiniLM-L6-v2` + Stub `ChatProvider`)
Source: [load_embedded_hybrid.json](file:///Users/aditya/Documents/cognitive-memory-hackathon/docs/load_embedded_hybrid.json) (`git sha 28b7318`, `1,000` seeded memories across `10` tenants, `4` workers, `15 s` steady):
- **Total:** `697` requests, **`0` errors (`0.0%`)**, **`46.36 rps`**, overall `p50=74.33 ms`, `p95=174.15 ms`, `p99=496.40 ms`
- **`retrieval_modes`:** `{"hybrid": 414}` (`100%` hybrid)
- **`embedding_cache`:** `561` hits / `336` misses (**`62.54%` hit rate**), size `335 / 4096`
- **RSS:** `473.69 MB → 495.64 MB` (flat after model load); **`index_queue_depth`:** `0–1`

| Endpoint | Count | Success Rate | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| `POST /v1/memories` (ingest) | `223` | `100.0%` | `25.08 ms` | `51.41 ms` | `218.76 ms` |
| `POST /v1/memories/retrieve` (hybrid) | `414` | `100.0%` | `85.17 ms` | `146.76 ms` | `478.77 ms` |
| `POST /v1/chat` (retrieve + stub LLM + ingest) | `60` | `100.0%` | `160.98 ms` | `488.54 ms` | `763.82 ms` |

### B. Scale & Query Path Measurements (SQLite — `100,000` Memories, `50` Tenants)
| Operation | Before | After | Speedup / Notes |
| --- | ---: | ---: | --- |
| Bulk seed (`10,000` memories, `20` tenants) | — | `0.219 s` (`45,596.7 rows/s`) | DB = `12.9 MB` |
| Bulk seed (`100,000` memories, `50` tenants) | — | `13.639 s` (`7,332.2 rows/s`) | DB = `135.9 MB` |
| `list_memories()` full scan vs `list_scoped_memories(limit=200)` @ `100k` | `p50=1,269.69 ms` / `p95=2,217.57 ms` | **`p50=2.33 ms` / `p95=2.53 ms`** | **`876×` faster p95** (`28b7318`) |
| `EmbeddingService` LRU cache (`200` calls, `5` topics, `2 ms` simulated pass) | `527.2 ms` (`200` calls) | **`13.4 ms` (`5` calls)** | **`39.3×` faster** (`c7a466e`) |
| FD check (`500` cycles `ApiKeyStore.verify_key` + `pending_index_sync_count`) | `8` open FDs | `9` open FDs | Flat (single pooled connection) |

## SLO Targets (Derived Only From Measured Data)

| SLI | Target SLO | Basis |
| --- | --- | --- |
| Endpoint success rate (per endpoint) | **≥ 99.0%** | Measured `100.0%` on all 3 endpoints (`load_embedded_hybrid.json`) |
| `POST /v1/memories` (ingest) latency | **p95 ≤ 150 ms**, **p99 ≤ 400 ms** | Measured `p95=51.41 ms`, `p99=218.76 ms` |
| `POST /v1/memories/retrieve` (hybrid) latency | **p95 ≤ 250 ms**, **p99 ≤ 600 ms** | Measured `p95=146.76 ms`, `p99=478.77 ms` |
| `POST /v1/chat` (stub LLM + retrieve + ingest) | **p95 ≤ 600 ms**, **p99 ≤ 900 ms** | Measured `p95=488.54 ms`, `p99=763.82 ms` |
| `list_scoped_memories(limit=200)` @ `100k` rows | **p95 ≤ 10 ms** | Measured `p95=2.53 ms` |
| **Live Compose 60m soak (with Qdrant stop/restart)** | **`unmeasured`** | Scheduled/dispatch in `.github/workflows/load-soak.yml` |
| **1M total memories live stack (4 vCPU / 16 GB)** | **`unmeasured`** | Requires cloud VM / CI runner (local Docker cannot pull PyPI) |
| **Unique-query (`--unique-queries`) 10m steady & spike** | **`unmeasured`** | Supported by `tests/load/run_benchmark.py --unique-queries` |

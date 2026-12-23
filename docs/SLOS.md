# Service Level Objectives (SLOs) — Phase 6

**Assumed single-node profile:** Docker Compose on one VM (`4 vCPU / 16 GB RAM`), ~50 tenants, up to ~100k memories per tenant over year 1, mixed traffic (`60%` retrieve, `30%` ingest, `10%` chat with stub LLM).

## Baseline Measurements (Local Embedded — `git sha 0a3e21d`)

> **Honest scope note:** Docker Desktop on the dev Mac times out reaching `files.pythonhosted.org`, so local measurements below ran **in-process against real SQLite + FastAPI middleware** (`macOS-27.3-arm64`, 8 cores, Python `3.14.8`, `10,000` seeded memories across `20` Zipf-skewed tenants). Full live Compose measurements (with Qdrant + FalkorDB + Prometheus) run via `.github/workflows/load-soak.yml` (`workflow_dispatch` / weekly schedule).

| Operation | Measured p50 | Measured p95 | Measured p99 | Notes |
| --- | ---: | ---: | ---: | --- |
| Bulk seed (`10,000` memories, `20` tenants) | — | — | `219 ms` total | `45,596.7 rows/s`, DB size `12.9 MB` |
| `list_memories(all=10,000)` (`cProfile`) | — | — | `226.15 ms` | 91% in `_deserialize_memory()` (`json.loads` 55 ms, `UUID.__init__` 53 ms) |
| `list_memories(tenant=2,778)` (`cProfile`) | — | — | `56.89 ms` | Top skewed tenant |
| `POST /v1/memories` (ingest, 8 workers) | `29.20 ms` | `40.77 ms` | `132.85 ms` | `1,276` reqs, `0` errors (`MEMORY_INDEXING_ENABLED=false`) |
| `POST /v1/chat` (no LLM key → clean `503`) | `18.28 ms` | `27.49 ms` | `210.22 ms` | `413` reqs, `0` unexpected errors |
| `POST /v1/memories/retrieve` (`indexing=false`) | `17.55 ms` | `23.20 ms` | `46.11 ms` | Returns `503` (Qdrant/FalkorDB disabled locally; full hybrid measured in CI/soak) |

- **Raw JSON artifact:** [load_baseline.json](file:///Users/aditya/Documents/cognitive-memory-hackathon/docs/load_baseline.json)
- **Local FD check (500 cycles of `ApiKeyStore.verify_key` + `pending_index_sync_count`):** `8 → 9` open FDs (single pooled connection, zero leak).

## Proposed Single-Node SLO Targets (with Measured Headroom)

| SLI | Target SLO | Error Budget / Alert | Headroom vs. Baseline |
| --- | --- | --- | --- |
| API Availability (non-`5xx`, excl. expected LLM `503`) | **≥ 99.5%** monthly | `HighHttp5xxRate` (`>5%` for 3m) | `0%` unexpected errors in baseline |
| `POST /v1/memories` (ingest) latency | **p95 ≤ 150 ms**, **p99 ≤ 400 ms** | Warn on CI smoke `> 500 ms` | ~`3.7×` p95 headroom (`40.77 ms` measured) |
| `POST /v1/memories/retrieve` (hybrid) latency | **p95 ≤ 250 ms**, **p99 ≤ 600 ms** | Validate on live Compose soak | Lexical/guard path `23.20 ms` p95; hybrid adds Qdrant+FalkorDB RTT |
| `POST /v1/chat` (excluding external LLM time) | **p95 ≤ 200 ms** overhead | Track `llm_latency_seconds` separately | ~`7.3×` headroom (`27.49 ms` measured) |
| Error rate under steady load | **≤ 0.5%** | CI PR smoke fails at `> 1.0%` | `0.0%` on ingest & chat |
| Index-sync queue lag | **p95 < 100 pending jobs** | `IndexSyncBacklogHigh` (`>100` for 5m) | Needs live `IndexSyncWorker` soak |
| Resource stability (60m soak) | RSS delta **< 10%**, FDs/threads flat | Manual review of `load-soak.yml` artifact | Local SQLite/key-store FD delta: `0` |

## Pending Live Measurements
- **60-minute soak (live Compose stack):** Run `.github/workflows/load-soak.yml` on a 4 vCPU / 16 GB runner or VM and update this table with hybrid retrieval p50/p95/p99, WAL growth, and Qdrant fault-injection recovery time.

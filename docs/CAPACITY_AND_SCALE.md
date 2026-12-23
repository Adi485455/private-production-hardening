# Capacity Model & Scale-Out Plan

## Single-Node Profile (4 vCPU / 16 GB RAM, Docker Compose)

Target envelope: **~50 tenants**, up to **~100k memories per tenant** (5M memories worst case; ~1M total realistic year-1 active working set).

### Measured Building Blocks (Local Mac — `git sha 0a3e21d`, see `docs/load_baseline.json`)
- **SQLite storage footprint:** `10,000` memories = `12.9 MB` (~`1.29 KB`/memory row incl. `evidence_records`, indexes, and `record_json`).
  - `100,000` memories ≈ **`130 MB`** DB
  - `1,000,000` memories ≈ **`1.3 GB`** DB
  - `5,000,000` memories ≈ **`6.5 GB`** DB (fits easily on SSD; WAL capped by `wal_checkpoint(TRUNCATE)`)
- **CPU embedding cache (`MEMORY_EMBEDDING_CACHE_SIZE=4096`):** `4096 × 384 × 4 bytes ≈ 6 MB` RSS max; simulated repeated-query workload improved **`527.2 ms → 13.4 ms` (`39.3×`)** with `97.5%` hit rate (`195/200`).
- **SQLite deserialization (`cProfile` at `10,000` rows):** `list_memories(all)` = `226.15 ms` (`91%` in `_deserialize_memory`: `json.loads` `55 ms`, `UUID.__init__` `53 ms`). Tenant-scoped queries (`2,778` rows) = `56.89 ms`.
- **Single-process ingest (`8` workers, `MEMORY_INDEXING_ENABLED=false`):** `p50 = 29.20 ms`, `p95 = 40.77 ms`, `0` errors.
- **FD leak check (500 cycles of `ApiKeyStore.verify_key` + `pending_index_sync_count`):** `8 → 9` open FDs (single pooled connection, flat).

### First Component That Saturates
1. **CPU-bound PyTorch/MiniLM embedding generation** on cache misses (unbatched ingest or high-cardinality unique queries) saturates 4 vCPU first — before SQLite or Qdrant.
2. **SQLite single-writer lock** (`synchronous=FULL`) saturates next under sustained concurrent ingest (`> ~50–100` writes/s on SSD).
3. **In-memory `MetricsRegistry` / `RateLimiter` / `SingleProcessLock`** prevents horizontal API scaling behind a load balancer without moving shared state out-of-process.

### Single-Node Safe Operating Point (Estimate Pending 60m Live Soak)
- **Active tenants:** `50`
- **Total memories:** up to `1M` comfortably on 16 GB RAM (`~1.3 GB` SQLite + `~1–2 GB` Qdrant HNSW + `~1 GB` API/PyTorch RSS + headroom)
- **Sustained mixed RPS:** validate exact ceiling via `.github/workflows/load-soak.yml` on a 4 vCPU / 16 GB VM.

## Scale-Out Path (When Single Node Saturates)

| Component | Current (Single Node) | Scale-Out Target |
| --- | --- | --- |
| **API process** | Single uvicorn process guarded by `.api.lock` | Stateless horizontal replicas behind a load balancer (remove `.api.lock` once state is externalized) |
| **Rate limiter / failed-auth limiter** | `InMemoryRateLimiter` (per-process) | Redis-backed sliding window implementing the same limiter interface |
| **Metrics** | In-process `MetricsRegistry` | Prometheus multiproc mode or push/sidecar scraping per replica pod |
| **Background workers** | `IndexSyncWorker` + `DreamWorker` in API lifespan | Separate worker Deployment claiming leases via DB (`FOR UPDATE SKIP LOCKED`) |
| **Canonical store** | `SQLiteMemoryRepository` | PostgreSQL implementing `MemoryRepository` (`Protocol`) |
| **Embeddings** | Local CPU MiniLM in-process | Dedicated embedding microservice or GPU/ONNX Runtime batching pool |

### Required PostgreSQL Contract Tests (Before Swapping Repository)
Do **not** implement Postgres yet; when adding `PostgresMemoryRepository`, it must pass the same repository contract suite covering:
1. CRUD lifecycle (`create`, `get`, `list_memories`, `update` with optimistic `expected_version`, `supersede`, `archive` terminal state).
2. Strict tenant isolation on every query (`tenant_id` scoping; zero cross-tenant reads, updates, deletes, or entity links).
3. Atomic evidence registration + memory insert in one transaction (rollback leaves neither row).
4. Concurrency-safe deduplication (`UNIQUE` partial index on `(tenant_id, scope, normalized_hash) WHERE status = 'active'`).
5. Idempotency key scoping (`tenant_id`, `method`, `path`, `key`), `in_progress` lock, and `422` payload mismatch.
6. Atomic tenant quota enforcement (`max_memories`, daily request count) under concurrent writers.
7. Outbox `index_sync_jobs` enqueue in the same transaction as canonical writes, `SKIP LOCKED` lease claims, attempts/dead-letter handling, and `pending_index_sync_count()`.
8. Audited hard-erasure (`erase_memory`, `erase_tenant`) leaving zero content residue and writing only minimal tombstones.
9. Versioned schema migrations failing fast when DB schema is newer than supported code.

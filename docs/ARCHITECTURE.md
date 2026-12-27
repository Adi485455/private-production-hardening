# Architecture

Cognitive Memory Engine is a provenance-preserving, multi-tenant memory API for LLM agents.

## Core Invariants
1. **Canonical store:** SQLite (WAL mode, `synchronous=FULL`, `PRAGMA secure_delete=ON`, schema v10) is the single source of truth. Qdrant (vectors) and FalkorDB/EmbeddedGraphIndex (graph) are derived and rebuildable.
2. **Decision vs. mutation:** JEV (`deterministic`, `gemini`, or `typesafe` with automatic auth/transient fallback) only recommends; `MemoryManager` / `PersistentMemoryService` mutates.
3. **Immutable history:** `ACTIVE -> SUPERSEDED -> ARCHIVED` (terminal), except the explicit, audited hard-erasure path (`erasure_tombstones` + fsynced hash-chained `tombstones.jsonl`).
4. **Evidence first:** Evidence metadata is stored atomically in SQLite alongside memory creation; raw bytes live in per-tenant content-addressed `ObjectStore` (`<tenant>/<hash[:2]>/<hash[2:]>`).
5. **Untrusted data:** Retrieved memories and user content are delimited as data, never instructions.

## Request & Background Flow
- **HTTP API (`FastAPI`):** Single uvicorn process per data directory enforced by `entrypoint.py` (pre-spawn validation) and `SingleProcessLock` (`fcntl.flock` on `<data_dir>/.api.lock`).
- **Concurrency:** SQLite WAL reads run lock-free via thread-local `query_only=ON` connections; writes serialize cleanly under `self._lock`. `PersistentMemoryService` does not keep an in-memory copy of SQLite memories (`manager._memories` stays empty).
- **Retrieval:** Hybrid RRF combining Qdrant vector search (with SHA-256 content-hash LRU embedding cache), graph expansion, canonical SQLite verification (filtering out superseded/archived/erased even if indexes lag), bounded `O(1)` scope content-length cache, and circuit breakers/deadlines with lexical fallback.
- **Sync & Evolution:** `IndexSyncWorker` drains the transactional outbox and runs signature-checked `reconcile()` (`(version, status, content_sha256)`). `DreamWorker` runs bounded consolidation with lease heartbeats and fencing tokens.
- **Observability:** Structured JSON logs with `X-Request-ID` propagation and secret redaction; bounded-label Prometheus `/metrics` (`route="unmatched"` on 404s) gated by `MEMORY_METRICS_TOKEN` or `platform_admin`.

## Further Reading
- Operations & lockfile refresh: [OPERATIONS.md](OPERATIONS.md)
- SLOs & measured baselines: [SLOS.md](SLOS.md)
- Capacity & scale-out plan: [CAPACITY_AND_SCALE.md](CAPACITY_AND_SCALE.md)
- Threat model: [THREAT_MODEL.md](THREAT_MODEL.md)
- Deployment guide: [DEPLOYMENT.md](DEPLOYMENT.md)

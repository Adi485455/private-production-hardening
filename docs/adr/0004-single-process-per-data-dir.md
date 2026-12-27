# ADR 0004: One API Process per Data Directory vs. Multi-Worker

- **Status:** Accepted
- **Date:** 2026-12-27

## Context
Uvicorn supports `--workers N` / `WEB_CONCURRENCY=N`, and CI smoke tests caught that uvicorn's multiprocessing supervisor exits `0` even when child workers fail startup. Meanwhile, this node holds in-process `MetricsRegistry`, `InMemoryRateLimiter`, `EmbeddingService._cache`, and background workers (`IndexSyncWorker`, `DreamWorker`).

## Options Considered
1. **Multi-worker per container:** requires Prometheus multiprocess mode, Redis-backed rate limiting, externalized embedding service, and separate worker processes to avoid duplicate background loops and multiplied memory (each worker loads ~450 MB PyTorch/MiniLM).
2. **One API process per data directory (recommended for single-node):** enforced by `entrypoint.py` (pre-uvicorn exit `1`) and `SingleProcessLock` (`fcntl.flock` on `<data_dir>/.api.lock`), with stop-first rolling deploys.

## Decision & Recommendation
Keep **one API process per data directory** for the single-node deployment (`compose.yaml`, `Dockerfile`). Do **not** raise or relax the single-process gate. When scaling beyond one node, follow [CAPACITY_AND_SCALE.md](../CAPACITY_AND_SCALE.md): externalize rate limiting to Redis, split workers into a dedicated lease-claiming process, move canonical storage to PostgreSQL behind `MemoryRepository`, and run stateless API replicas.

## Consequences
- Predictable memory footprint (one PyTorch/MiniLM instance per container).
- `MetricsRegistry` and `InMemoryRateLimiter` remain exact per node.
- Network filesystems (NFS/SMB/EFS) are unsupported for `.api.lock`; rolling deploys must use stop-first ordering.

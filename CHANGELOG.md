# Changelog

All notable changes to Cognitive Memory Engine are documented in this file.

## Unreleased (post `v0.1.0-rc2`)
### Added
- `StubChatProvider` (`MEMORY_CHAT_PROVIDER=stub`), strictly forbidden when `MEMORY_ENV=production`.
- Per-stage retrieval timings (`stage_timings_ms`) and manual `load-diagnose.yml` Compose workflow.
- Bounded `O(1)` scope content-length cache and indexed SQL `sum_active_content_length()`.
- SHA-256 content-hash LRU cache on `EmbeddingService` (`MEMORY_EMBEDDING_CACHE_SIZE`) with eviction on `erase_memory` and clear on `erase_tenant`.
- `SingleProcessLock` (`flock` on `.api.lock`) and pre-uvicorn `entrypoint.py` validation.
- Phase 6 load harness (`tests/load/`), `docs/SLOS.md`, `docs/CAPACITY_AND_SCALE.md`, `docs/ARCHITECTURE.md`, `docs/API.md`, `docs/openapi.json`, `docs/DEPLOYMENT.md`, `SECURITY.md`, `CONTRIBUTING.md`.
- CI jobs: `compose-smoke`, `load-smoke`, `load-soak.yml`, `quality` (`ruff`, `mypy --strict`, OpenAPI check, `pytest-cov`), `trivy`, and Python `3.11`/`3.12`/`3.14` matrix.

### Fixed
- Eliminated `PersistentMemoryService.manager._memories` write-only leak in SQLite mode (`1,474 -> 185 B/mem`).
- Removed global `RLock` from SQLite WAL read paths and added thread-local `query_only=ON` read connections (`get` @ 8w: `4,811 -> 22,714 rps`).
- Updated `IndexSynchronizer.reconcile()` to compare `(version, status, content_sha256)` signatures instead of re-embedding all memories on every tick.
- Replaced per-retrieve `_list_tenant_memories()` scan with SQL `sum_active_content_length()`.
- Fixed `TypeSafeJEVAdapter` to fall back to deterministic JEV on `401`/`403` auth errors instead of returning `500`.
- Fixed `backup_cli` to skip `.object-*` temp files and verify post-copy completeness against `evidence_records`.
- Fixed `route_template()` returning raw paths on 404s (now `"unmatched"`).
- Fixed `echo | grep -q` `SIGPIPE` under `pipefail` in CI smoke scripts.

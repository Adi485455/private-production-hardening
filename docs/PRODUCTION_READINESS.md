# Production Readiness Audit (Definition of Done)

Updated: 2026-12-27 · Branch: `production-hardening`

## Definition of Done Checklist
| Criterion | Status | Evidence |
| --- | --- | --- |
| All suites green in CI; no unexplained skips | **PARTIAL / UNVERIFIED** | Local `.venv/bin/pytest tests/ -rs -q`: `377 passed, 2 skipped` (live provider tests require `RUN_LIVE_TESTS=1`). New `quality`/`trivy`/`py3.11` CI jobs awaiting push. |
| Cross-tenant isolation tests pass | **MET** | OpenAPI sweep, Qdrant/graph/SQLite isolation tests, `test_concurrent_sqlite_reads.py`, `test_task4_invariants.py`. |
| Fault-injection & degraded-mode tests pass | **MET** | `compose-smoke` live Qdrant stop/restart + alert fire/resolve passed in CI; `test_typesafe_invalid_key_http.py` covers 401/403 fallback. |
| Crash-recovery, migration & erasure tests pass | **MET** | Schema v1–v10, `test_tombstone_crash_and_real_drill.py` (`os._exit(99)` between fsync and DB erase), `test_backup_temp_files.py`. |
| Restore drill passes (1,000+ memories, encrypted, offsite log) | **MET** | `scripts/restore_drill.py` (`1,005` seeded, `20` concurrent writes, AES-256-GCM, offsite `tombstones.jsonl`, key revocation replay, dream DB cleanup). |
| Load & soak results meet documented SLOs | **NOT MET / UNVERIFIED** | Retrieve SQL agg (`3483a52`), lock-free WAL reads (`9b37475`), O(1) cache (`5a158e1`, `75b940f`), signature-checked `reconcile()` (`0850239`), and `manager._memories` leak fix (`f594792`) are committed, but a **fresh 60m live Compose soak** on these fixes has **not yet run**. |
| Benchmarks on a public dataset reproducible from repo | **PARTIAL** | Local deterministic LoCoMo-format subset (`evaluation/locomo_subset.json`, `eval_retrieval.py`, CI gate) is committed; full public LoCoMo/LongMemEval leaderboard run is **NOT MET**. |
| Runbooks exist and have been exercised | **PARTIAL** | 8 runbooks in `docs/runbooks/`; `restore-from-backup`, `provider-outage`, and SQL/backup checks verified; `index-drift` and `key-rotation` require manual live execution (`docs/runbooks/README.md`). |

## Remaining P0 / P1 Items
- **P0 (blocking production GA):** None known in code invariants.
- **P1 (before calling production-ready):**
  1. Push `production-hardening` and verify green **60m live Compose soak** (`load-soak.yml`) meeting `<=1%` error rate, `<=500ms` p95 outside fault window, and `<20% / <64MB` container RSS growth (verify native PyTorch/Qdrant/FalkorDB memory).
  2. Verify newly added CI `quality` (`ruff`, `mypy --strict`, `pytest-cov` baseline) and `trivy` jobs on GitHub Actions; tighten `continue-on-error` after fixing any reported lint/type findings.
  3. Execute `index-drift.md` and `key-rotation.md` runbooks once against a live staging stack.
  4. Run full public LoCoMo / LongMemEval dataset evaluation (separate from the local 10-query CI gate).

# Ship Status Log

| Task | Commit | Test Counts | Evidence | Notes |
| --- | --- | --- | --- | --- |
| 1. Retrieve SQL aggregate + lock-free WAL reads | `3483a52`, `ded5823`, `9b37475` | `369 passed, 2 skipped` | **unit-only / local 1k & 10k bench** | `1k` `1w`: get `0.01/0.03ms`, agg `0.84/1.23ms`; `1k` `8w`: get `0.06/0.51ms`, agg `11.22/16.38ms`. `10k` `1w`: get `0.01/0.02ms`, agg `10.36/10.69ms`; `10k` `8w`: get `0.03/0.93ms`, agg `125.28/132.87ms`. |
| 2. O(1) bounded scope content-length cache | `5a158e1` | `1 passed` | **unit-only** | Bounded `(10k entries, 30s TTL)` cache invalidated on create/erase stops `ranking_ms` growing with tenant size. Remaining per-memory RSS growth in container is native PyTorch/MiniLM/Qdrant/FalkorDB memory (Python `manager._memories` leak already removed in `f594792`). |
| 3. Wrong/revoked TypeSafe key -> no 500 | *(this commit)* | `test_typesafe_invalid_key_http.py` | **unit-only (HTTP TestClient)** | `TypeSafeJEVAdapter.evaluate()` now catches 401/403/auth errors, logs warning without key, increments `jev_fallback_total`, and falls back to deterministic JEV. |
| 4. Entity tenant IDs, no `LIKE`, `pending_hashes_json`, PII redaction | *(this commit)* | `test_task4_invariants.py` | **unit-only** | All 4 intact in code; added unified verification test suite. |

# Production Readiness Audit (`docs/PRODUCTION_READINESS.md`)

**Audit Date:** 2026-12-18  
**Baseline Test Run:** `.venv/bin/python -m pytest tests/ -q` → **229 passed, 2 skipped** (`test_live_providers.py` skipped when `RUN_LIVE_TESTS != 1`), `7.76s`  
**Scope:** Full codebase audit against multi-tenant, single-node-first production requirements (Phases 1–7), with zero code changes in Phase 0.

---

## 1. Doc-vs-Code Mismatches Found

| Document | Mismatch vs. Actual Code |
|---|---|
| `COMPLETE_PROJECT_REFERENCE.md` | Stale vs. current `HEAD`: still reports `206 passed`, and still lists `POST /v1/chat`, `DELETE /v1/memories/{memory_id}`, `MEMORY_JEV_PROVIDER`, and API-key auth / rate limiting under **Section 5: Future Roadmap**, even though all four are now implemented in `app.py`, `dependencies.py`, `middleware.py`, and `chat_provider.py`. |
| `README.md` | Reports `229 passed` without noting the `2 skipped` opt-in live tests (`tests/phase6/test_live_providers.py`). Also lists `GET /v1/memories/stats` and `GET /v1/memories/graph` as scoped by `scope` query param, whereas true multi-tenant isolation is not yet enforced at the repository layer. |

---

## 2. Multi-Worker (`uvicorn --workers > 1`) Breakage Analysis

Running more than one Uvicorn worker process breaks multiple assumptions in the current codebase:

| Component | File & Line | What Breaks with `workers > 1` | Severity |
|---|---|---|---|
| **`MemoryManager` in-memory cache + `RLock`** | `src/memory_engine/kernel/manager.py:22-24`, `src/memory_engine/storage/persistent_memory_service.py:41,51-53` | `PersistentMemoryService.__init__` loads SQLite rows once into `self.manager._memories` (`dict`) and guards mutations with an in-process `RLock`. Worker B never sees writes made by Worker A and will fail or serve stale in-memory state. | **P0** |
| **`@lru_cache` singletons** | `src/memory_engine/api/dependencies.py:30,84,131,153` | `get_memory_service()`, `get_evidence_registry()`, `get_memory_orchestrator()`, `get_dream_orchestrator()` create per-process singletons. | **P0** |
| **Background workers in `lifespan`** | `src/memory_engine/api/app.py:71-106` | `IndexSyncWorker` (`app.py:82`) and `DreamWorker` (`app.py:93`) are started inside FastAPI `lifespan` in **every** worker process. Multiple `IndexSyncWorker` threads race on `index_sync_jobs`; multiple `DreamWorker` threads contend on `dream_jobs.sqlite3` and duplicate work. | **P0** |
| **`EmbeddedGraphIndex` (embedded backend)** | `src/memory_engine/storage/in_memory_graph.py:12-21`, `src/memory_engine/api/dependencies.py:58` | Purely in-process Python dicts guarded by `RLock`. Graph writes in Worker A are invisible to Worker B. | **P0** |
| **`QdrantClient(path=...)` (embedded backend)** | `src/memory_engine/api/dependencies.py:56-59` | Local file-backed Qdrant takes an exclusive file lock; a second worker process crashes on startup. | **P0** |
| **`InMemoryRateLimiter`** | `src/memory_engine/api/middleware.py:21-56` | Per-process `dict[str, deque[float]]` with `RLock`; effective rate limit multiplies by the number of workers. | **P1** |

---

## 3. Non-Atomic Boundaries & Crash Windows

1. **Evidence Registry (JSON + ObjectStore) vs. Memory Write (SQLite):**
   - `src/memory_engine/api/orchestrator.py:200` (`self.evidence_registry.register(...)`) and `src/memory_engine/api/app.py:224` (`evidence_registry.register(...)`) write to `evidence.json` and `objects/` **before** `self.memory_service.create(...)` (`orchestrator.py:271`, `app.py:242`) commits to `memories.sqlite3`.
   - If the SQLite transaction fails or the process crashes in between, an unreferenced evidence record and object blob remain orphaned (`evidence.json` is also a single JSON file rewritten on every register, not transactional with SQLite).
2. **Dream Queue (`dream_jobs.sqlite3`) vs. Dream Result Store (`dream_results.sqlite3`):**
   - `src/memory_engine/api/dependencies.py:165-167` and `src/memory_engine/api/app.py:1030-1032` store jobs and results in **two separate SQLite databases**.
   - In `src/memory_engine/dreaming/orchestrator.py:207-216`, `self.result_store.save(...)` executes first, and `self.queue.save(completed)` executes second. A crash between those two calls leaves a `RUNNING` job forever (no stuck-job lease/reaper exists) while `dream_results.sqlite3` already holds the result—and `DreamResultStore.save()` (`result_store.py:41`) rejects duplicate writes on retry.
3. **Canonical Commit vs. Derived Index Sync:**
   - `SQLiteMemoryRepository` enqueues `index_sync_jobs` inside the canonical transaction (`sqlite_memory_repository.py:275`), which is good, **but** `PersistentMemoryService.create()` (`persistent_memory_service.py:90-98`) immediately calls `sync_memory()` best-effort and swallows exceptions.
   - `DreamOrchestrator._execute()` (`dreaming/orchestrator.py:139-165`) writes `dream_relationships` to SQLite then directly calls `self.graph_index.upsert_memory_relationship(...)` without an outbox retry record; if FalkorDB is down, the Dream relationship is never retried.
   - No `dead_letter` state, max-attempt cap, or drift-detection metric exists for `index_sync_jobs` (infinite retries capped at 300s backoff in `sqlite_memory_repository.py:780`).

---

## 4. Duplicate Check Race in `MemoryOrchestrator`

- **Location:** `src/memory_engine/api/orchestrator.py:100-121, 165-169, 271`
- `MemoryOrchestrator.process()` reads `_candidate_existing_memories()` (`orchestrator.py:100`), passes the snapshot to `self.jev.evaluate()` (`orchestrator.py:167`), and only later inserts into SQLite (`orchestrator.py:271`).
- Two concurrent identical `POST /v1/experiences` or `POST /v1/conversations/ingest` requests both see no match, both receive `JEVAction.STORE`, and both insert duplicate active memories. There is no normalized-content hash or partial `UNIQUE` index in `sqlite_memory_repository.py`.

---

## 5. Untrusted Input Audit (Prompts, Logs, Queries, File Paths)

| Surface | File & Line | Finding & Risk |
|---|---|---|
| **FalkorDB / Cypher** | `src/memory_engine/storage/graph_index.py:106-116` | `relation_type` is validated with `replace("_", "").isalnum()` (`graph_index.py:101`) and interpolated via `f"""... MERGE (source)-[r:{relation_type} ..."""`. All other Cypher queries (`lines 37, 62, 77, 151, 193, 234, 249`) use `$param` binding, **but** no allowlist of relation types or strict length/character validation exists for `scope` or IDs entering graph queries. |
| **SQLite / SQL** | `src/memory_engine/storage/sqlite_memory_repository.py` | All SQL queries use `?` placeholders; no string-interpolated SQL found. However, `memories` stores `scope` and `status` inside `record_json` rather than indexed columns, forcing full-table scans (`list_memories()` at `line 630`). |
| **Prompts (Chat)** | `src/memory_engine/api/app.py:1148-1176` | Retrieved memories are delimited inside `<retrieved_memories>...</retrieved_memories>` with `_sanitize_memory_text()` (`line 1100`) escaping `<retrieved_memories>` tags. However, per-memory snippet length is uncapped (only total `data_body` is truncated at `max_data_chars`), and `cleaned_message` is placed directly after the block. |
| **Prompts (Gemini JEV)** | `src/memory_engine/decision/gemini_adapter.py:58-59` | `candidate.content` and `existing_payload` are JSON-serialized into the prompt **without** explicit untrusted-data delimiters or instruction-isolation warning. |
| **Logs** | `src/memory_engine/api/app.py:1219`, `chat_provider.py:68,108` | Chat endpoint (`app.py:1219`) logs only exception type, not message content. **However**, `sqlite_memory_repository.py` / `uvicorn` / exception tracebacks on unhandled 500s could expose user strings or internal paths if not wrapped in a global structured error handler. |
| **File Paths** | `src/memory_engine/storage/object_store.py:25-32`, `evidence_registry.py:124-135`, `dependencies.py:33-36` | `ObjectStore._path_for()` strictly validates 64-char lowercase hex SHA-256 (`line 27`). `EvidenceRegistry` uses UUID-validated `EvidenceId` keys. `MEMORY_DATA_DIR` comes from env. No user-controlled path traversal found in current endpoints. |

---

## 6. Auth, Studio UI, CORS, Request Limits & `/docs`

| Check | File & Line | Status & Finding |
|---|---|---|
| **Studio UI with `MEMORY_API_KEYS`** | `src/memory_engine/api/static/index.html:27,172-190` | **Fixed/Verified:** UI has `#api-key-input` (persisted in `localStorage`) and `apiFetch()` attaches `X-API-Key` to all `/v1/...` requests. |
| **Constant-time key comparison** | `src/memory_engine/api/middleware.py:73` | **Implemented:** Uses `hmac.compare_digest(provided, expected)`. However, keys are still stored/compared as plaintext env strings (not salted hashes, no per-tenant mapping, no key scopes or rotation/revocation). |
| **CORS** | `src/memory_engine/api/app.py:116-130` | **Risk (P1):** Defaults `CORS_ORIGINS` to `"*"` (`line 116`) instead of strict empty/deny-by-default allowlist in production. |
| **Request size limits** | `src/memory_engine/api/schemas.py`, `middleware.py` | **Missing (P1):** Field-level `max_length` exists on Pydantic models (`100_000`–`200_000` chars), but there is **no HTTP body size limit middleware** (`Content-Length` / streaming cap) before JSON parsing. |
| **`/docs` & `/openapi.json` exposure** | `src/memory_engine/api/middleware.py:17`, `app.py:109` | Protected by `X-API-Key` when `MEMORY_API_KEYS` is set, **but** still enabled in production mode and openly accessible when `MEMORY_API_KEYS` is unset. |

---

## 7. Prioritized Gap List (Phases 1–7)

### P0 — Data Loss, Security, or Corruption (Must Fix First)
1. **Non-atomic Evidence + Memory writes** (`orchestrator.py:200,271`, `app.py:224,242`, `evidence_registry.py`): Move evidence metadata into SQLite in the same transaction as `memories` + `domain_events`; keep `ObjectStore` for bytes with orphan GC.
2. **Duplicate check race** (`orchestrator.py:167,271`): Add normalized content hash + partial `UNIQUE` index on active memories per `(tenant_id, scope, content_hash)` in SQLite.
3. **Multi-worker state corruption** (`manager.py:24`, `dependencies.py:30-153`, `app.py:71-106`, `in_memory_graph.py:12`): Remove process-local authoritative state/caches for writes, separate background workers from API lifespan, or enforce single-worker lock until Postgres/Redis scale-out.
4. **Dream Queue vs. Result Store split-brain & stuck jobs** (`dependencies.py:165-167`, `dreaming/orchestrator.py:207-216`): Unify into one SQLite DB/transaction and add a `RUNNING` lease timeout + stuck-job reaper.
5. **No true multi-tenant isolation** (`sqlite_memory_repository.py`, `vector_index.py`, `graph_index.py`, `app.py`): `scope` is a user-supplied string, not an authenticated `tenant_id` bound to API keys at the repository/Qdrant/FalkorDB layers.
6. **Plaintext API keys & no key scopes/rotation** (`middleware.py:66-73`): Store salted hashes, support key scopes (`read`, `write`, `admin`), rotation/revocation, and admin CLI.
7. **No schema migrations or SQLite durability pragmas** (`sqlite_memory_repository.py:42-125`): Add versioned SQL migrations, `busy_timeout`, `synchronous`, hot-query indexes (`tenant_id, scope, status`), and startup `PRAGMA integrity_check`.
8. **No Idempotency-Key support** (`app.py`): `POST`/`PATCH`/`DELETE` retries can duplicate or conflict.
9. **No audited hard-erasure or tenant export** (Phase 3): Cannot satisfy GDPR/tenant deletion across SQLite, `ObjectStore`, Qdrant, and FalkorDB.

### P1 — Reliability, Resilience & Observability
1. **Index sync poison jobs & drift** (`sqlite_memory_repository.py:780`, `index_sync.py`): Add max-attempt dead-letter state and verified `reconcile` drift repair.
2. **HTTP hardening & error leakage** (`app.py`, `middleware.py`): Request body size limit, strict CORS default, security headers, trusted-proxy config for `X-Forwarded-For`, disable `/docs` in `MEMORY_ENV=production`, global non-leaking error handler.
3. **Outbound timeouts, retries & circuit breakers** (`vector_index.py`, `graph_index.py`, `chat_provider.py`, `gemini_adapter.py`, `typesafe_adapter.py`): Qdrant/FalkorDB calls lack explicit timeouts/circuit breakers; add degraded-mode fallbacks and graceful `SIGTERM` shutdown/draining.
4. **Prompt-injection hardening in `GeminiJEVAdapter`** (`gemini_adapter.py:58-59`) and per-memory snippet caps in `/v1/chat`.
5. **Observability & Backups**: Structured JSON logs with `X-Request-ID`, Prometheus `/metrics`, `/ready` vs. cheap `/health`, SQLite online backup + restore drill, and `docs/runbooks/`.
6. **O(N²) Dream discovery & `list_memories()` full scans** (`dreaming/discovery_engine.py:109`, `app.py:279,303,352`): Replace full-table scans and all-pairs comparisons with indexed queries and entity/vector-neighbor candidate generation.

### P2 — Polish, Evaluation & Release Engineering
1. **Public dataset evaluation harness** (`evaluation/`): Run LoCoMo / LongMemEval baselines (no-memory, full-context, vector-only, vector+graph, Dream) + CI quality gate + `as_of` historical retrieval.
2. **Supply chain & CI**: Lockfile with hashes, `pip-audit`, non-root read-only `Dockerfile`, GitHub Actions CI matrix, `CHANGELOG.md`, `docs/THREAT_MODEL.md`, `docs/SLOS.md`.

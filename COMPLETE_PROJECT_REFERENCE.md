# Cognitive Memory Engine — Complete Technical Reference & Future Roadmap

**Repository / Workspace:** `/Users/aditya/Documents/cognitive-memory-hackathon`  
**Package:** `cognitive-memory-engine` (`v0.1.0`, Python `>=3.11`, verified on `3.14.8`)  
**API Version:** `v1.0.0` (FastAPI + Pydantic v2)  
**Verified Test Status:** **206 passed** (`0` failed, `4.49s` via `.venv/bin/python -m pytest tests/ -q`)

---

## 1. Core Philosophy & Architectural Invariants

1. **SQLite is the Single Canonical Source of Truth:** Every accepted memory, version, lifecycle status, domain event, entity, and Dream relationship lives canonically in `SQLiteMemoryRepository`.
2. **Derived Indexes Are Eventually Consistent:** Qdrant (`VectorIndex`) and FalkorDB / `EmbeddedGraphIndex` (`GraphIndex`) are derived read/traversal indexes. Writes to canonical SQLite enqueue a durable job in `index_sync_jobs`; if an index write fails, `IndexSyncWorker` retries with exponential backoff (`min(2 ** min(attempts, 8), 300)` seconds) and runs periodic full reconciliation.
3. **JEV Decides, MemoryManager Mutates:** Decision engines (`JEV`, `GeminiJEVAdapter`, `TypeSafeJEVAdapter`) only return a `JEVDecision` recommendation. They never mutate storage directly.
4. **Immutable Provenance:** Raw evidence bytes are stored once in content-addressed SHA-256 `ObjectStore` files and registered in `EvidenceRegistry` **before** any canonical memory is persisted.
5. **History Is Never Destroyed:** Memories transition `ACTIVE -> SUPERSEDED -> ARCHIVED` (or `ACTIVE -> ARCHIVED`); archived memories are terminal and immutable, preserving full auditability in `domain_events`.

---

## 2. Layer-by-Layer Module & File Reference

### 2.1 Layer 1: Canonical Kernel (`src/memory_engine/kernel/`)
| File | Key Symbols & Exact Behavior |
|---|---|
| `ids.py` | `StableId` (UUIDv4-validated frozen dataclass), `MemoryId`, `EntityId`, `RelationshipId`, `EvidenceId`, `EventId`, `DecisionId`. |
| `identity.py` | `new_id(id_type)`, `require_id_type(value, expected_type)`. |
| `models.py` | `MemoryStatus` (`active`, `superseded`, `archived`); `MemoryType` (**6 types**: `episodic`, `semantic`, `procedural`, `preference`, `temporal`, `reflective`); `Evidence` (requires non-empty `source`, `content_hash`, tz-aware `observed_at`); `Entity` (`entity_id`, `name`, `entity_type`, `scope`, `aliases`); `Relationship` (`source_entity_id`, `target_entity_id`, `relation_type`, `confidence` 0..1, `valid_from`/`valid_until`); `Memory` (frozen dataclass with `version >= 1`, `importance` 0..1, `confidence` 0..1, `evidence_ids` non-empty, `entity_ids`, `supersedes`, `valid_from`/`valid_until`, `metadata`). |
| `lifecycle.py` | `_ALLOWED_TRANSITIONS`: `ACTIVE -> {SUPERSEDED, ARCHIVED}`, `SUPERSEDED -> {ARCHIVED}`, `ARCHIVED -> {}`. `can_transition()`, `transition()`. |
| `versioning.py` | `VersionConflictError`, `validate_expected_version(current, expected)`, `next_version(current)`. |
| `events.py` | `MemoryEventType` (`memory.created`, `memory.updated`, `memory.superseded`, `memory.archived`, `memory.reinforced`, `memory.relationship_created`); `MemoryDomainEvent` (`event_id`, `event_type`, `memory_id`, `memory_version`, `occurred_at`, `operation_id`, `metadata`). |
| `manager.py` | `MemoryManager` (in-memory `RLock`-guarded mutation boundary with `create`, `get`, `list_memories`, `list_events`, `update`, `supersede`, `archive`). Raises `MemoryNotFoundError` on missing ID. |

---

### 2.2 Layer 2: Formation & Extraction (`src/memory_engine/formation/`)
| File | Key Symbols & Exact Behavior |
|---|---|
| `ingestion.py` | `MemoryEvent`, `ExperienceIngestor.ingest()` — collapses whitespace (`" ".join(content.split())`), validates non-empty string & timezone-aware `occurred_at`, generates UUIDv4 `event_id`. |
| `candidate.py` | `CandidateMemory`, `CandidateBuilder.build()` — packages normalized `MemoryEvent` with `memory_type`, `importance`, `confidence`, `entity_ids`, and `source_occurred_at` metadata. |
| `extractor.py` | **`EntityExtractor`**: generates deterministic UUIDv5 `EntityId` (`uuid5(NAMESPACE_URL, f"cognitive-entity:{scope}:{normalized}")`) so repeated entity mentions across turns/sessions always share the same `EntityId`. Extracts 24+ known tech/org keywords (`Python`, `FastAPI`, `Qdrant`, `FalkorDB`, `Docker`, etc.), multi-word capitalized phrases (`Project Orion`), and mid-sentence proper nouns.<br>**`TemporalExtractor`**: infers `valid_from` / `valid_until` (`currently`, `now`, `yesterday`, `last week`, `next week`, `tomorrow`, explicit `20xx` years) and `MemoryType` hints (`reflective`, `preference`, `procedural`, `episodic`, `temporal`).<br>**`EpisodeSegmenter`**: splits multi-turn transcripts (`User:` / `Assistant:` or sentences) into `EpisodeDraft` chunks (default `max_turns_per_episode=2`), extracting entities & temporal metadata per episode. |

---

### 2.3 Layer 3: JEV Decision Layer (`src/memory_engine/decision/`)
| File | Key Symbols & Exact Behavior |
|---|---|
| `jev.py` | `JEVAction` (12 enum members: `store`, `ignore`, `update`, `merge`, `supersede`, `reinforce`, `conflict`, `create_relation`, `uncertain`, `escalate`, `archive`, `decay`).<br>`JEVDecision` (`action`, `reason`, `matched_memory_id`, `target_memory_ids`, `confidence`, `requires_review`, `metadata`).<br>`JEV.evaluate()` deterministic rules:<br>1. `confidence < 0.3` → `UNCERTAIN` (`requires_review=True`)<br>2. Normalized case-folded exact match in same scope → `IGNORE`<br>3. Jaccard token overlap `>= 0.20` + correction markers (`actually`, `correction`, `i meant`, `to clarify`, `updated to`) → `UPDATE`<br>4. Jaccard `>= 0.20` + temporal change markers (`now`, `no longer`, `instead`, `switched to`, `replaced`, `currently`) → `SUPERSEDE`<br>5. Jaccard `>= 0.25` + contradiction markers (`not`, `don't`, `doesn't`, `never`, `no longer`) → `CONFLICT` (`requires_review=True`)<br>6. Jaccard `>= 0.70` and longer content → `MERGE`<br>7. Jaccard `>= 0.50` → `REINFORCE`<br>8. Shared `entity_ids` with active memories → `CREATE_RELATION`<br>9. Otherwise → `STORE`. |
| `gemini_adapter.py` | `GeminiJEVAdapter(model="gemini-2.5-flash")` — calls `google.genai.Client(api_key=GEMINI_API_KEY)` with up to 15 active memories in scope, parses JSON `JEVDecision`, validates `matched_memory_id` against real active IDs, and falls back to deterministic `JEV` if `GEMINI_API_KEY` is missing or an error occurs. |
| `typesafe_adapter.py` | `TypeSafeJEVAdapter(model="jev-latest")` — calls `TypeSafeClient.system_one()` with `Choice`, `Score`, and `Noul` questions; maps qualitative evidence scores (`weak=0.35`, `moderate=0.65`, `strong=0.90`). |

---

### 2.4 Layer 4: Storage & Index Synchronization (`src/memory_engine/storage/`)
| File | Key Symbols & Exact Behavior |
|---|---|
| `sqlite_memory_repository.py` | WAL-mode SQLite (`PRAGMA foreign_keys = ON`, `timeout=10.0`). **5 tables**:<br>- `memories(memory_id TEXT PRIMARY KEY, version INTEGER, record_json TEXT)`<br>- `domain_events(event_id TEXT PRIMARY KEY, memory_id, memory_version, occurred_at, record_json)` + `idx_events_memory`<br>- `dream_relationships(relationship_id TEXT PRIMARY KEY, source_memory_id, target_memory_id, relation_type, confidence, status, reason, evidence_ids_json, created_at, updated_at)`<br>- `index_sync_jobs(memory_id TEXT PRIMARY KEY, requested_version, attempts, last_error, updated_at)`<br>- `entities(entity_id TEXT PRIMARY KEY, scope, name, entity_type, record_json)` |
| `object_store.py` | `ObjectStore` — SHA-256 content-addressed file storage (`root/<hash[:2]>/<hash[2:]>`) with atomic `mkstemp` + `fsync` + `os.link`. |
| `evidence_registry.py` | `EvidenceRegistry` — atomic JSON registry (`evidence.json`) linking `EvidenceId` to `ObjectStore` SHA-256 `content_hash`. |
| `domain_event_store.py` | `DomainEventStore` — JSON file-backed event log (`domain_events.json`) used when running with non-SQLite `CanonicalMemoryRepository`. |
| `persistent_memory_service.py` | `PersistentMemoryService` — coordinates `MemoryManager` + `SQLiteMemoryRepository` + `IndexSynchronizer`. Supports `create`, `create_superseding`, `update`, `reinforce`, `supersede`, `archive`, `record_dream_relationship`, `list_events`, `list_events_for_memory`. Best-effort syncs to derived indexes after canonical commit. |
| `embeddings.py` | `EmbeddingService` — lazy-loaded `sentence-transformers/all-MiniLM-L6-v2` (`DEFAULT_EMBEDDING_DIMENSION = 384`), normalized `float32` vectors, rejects empty text or non-finite values. |
| `vector_index.py` | `VectorIndex` — Qdrant collection `cognitive_memories` (`COSINE`, size `384`, keyword payload indexes on `scope` and `status`). Point IDs via `uuid5(NAMESPACE_URL, f"cognitive-memory:{memory_id}")`. `search()` filters by `scope` and `status="active"`. |
| `graph_index.py` | `GraphIndex` — FalkorDB (`host=127.0.0.1`, `port=6380`, graph `cognitive_memory`). Writes `:Memory`, `:Entity`, `[:MENTIONS]`, `[:RELATED_TO]`, and custom entity relationships. `expand_from_memories()` traverses 1-hop `RELATED_TO` + 2-hop shared `:Entity` (`MENTIONS`) neighbors. |
| `in_memory_graph.py` | `EmbeddedGraphIndex` — thread-safe in-memory implementation of the exact `GraphIndex` contract for zero-Docker / single-container deployments. |
| `index_sync.py` | `IndexSynchronizer` — `sync_memory()`, `process_pending()` (respects retry backoff), and `reconcile()` (rebuilds derived indexes from canonical SQLite). |
| `index_sync_worker.py` | `IndexSyncWorker` — daemon thread (`poll_interval_seconds=2.0`, `reconcile_interval_seconds=60.0`). |

---

### 2.5 Layer 5: Hybrid Retrieval (`src/memory_engine/retrieval/`)
| File | Key Symbols & Exact Behavior |
|---|---|
| `engine.py` | `RetrievalEngine.retrieve()` executes 5 stages:<br>1. **Vector Seeds:** Qdrant `vector_index.search(query, scope, limit=max(limit*3, 20))`.<br>2. **Graph Expansion:** `graph_index.expand_from_memories(seed_ids)` + entity-seeded `graph_index.search_related_memories()` using `EntityExtractor.extract(query)`.<br>3. **Lexical Fallback:** If `vector_index is None`, scores active same-scope memories by token overlap.<br>4. **Canonical Verification & RRF Scoring:** Verifies `status == ACTIVE`, `scope == scope`, and `valid_until >= now` in SQLite; computes:<br>`score = (rrf_score * 30.0) + (0.45 * vector_score) + (0.10 * importance) + (0.05 * confidence)` where `rrf_score = 1/(60 + v_rank) + 0.85/(60 + g_rank)`. Attaches verified `Evidence` bytes.<br>5. **Token-Budgeted Context Assembly:** Caps context at `max_context_tokens * 4` chars and computes `raw_history_tokens_estimate` vs `context_tokens_estimate`. |

---

### 2.6 Layer 6: Dream Engine (`src/memory_engine/dreaming/`)
| File | Key Symbols & Exact Behavior |
|---|---|
| `config.py` | `DreamConfig`: `max_memories_per_job=100`, `max_relationships_per_job=50`, `max_duplicate_candidates_per_job=50`, `max_conflict_candidates_per_job=50`, `max_attempts=3`. |
| `models.py` | `DreamJobStatus` (`pending`, `running`, `completed`, `failed`), `DreamJob`, `DreamResult`. |
| `engine.py` | `DreamEngine` — `start_job()`, `complete_job()`, `fail_job()` state validation. |
| `queue.py` | `DreamQueue` — SQLite WAL-mode `dream_jobs` table (`dream_jobs.sqlite3`) with `BEGIN IMMEDIATE` atomic `claim_next()`, `enqueue()`, `save()`, `get()`, `list_jobs()`. |
| `candidate_selector.py` | `DreamCandidateSelector.select()` — filters `ACTIVE` memories, restricts to `job.target_memory_ids` if set, sorts deterministically by `(-importance, -confidence, created_at, memory_id)`. |
| `discovery.py` & `discovery_engine.py` | `MemoryDiscoveryEngine.discover()` — pairwise within same `scope`:<br>- `DuplicateCandidate`: token Jaccard similarity `>= 0.8`<br>- `RelationshipCandidate`: shared `entity_ids` (`relation_type="shares_entity"`, `confidence=0.8`)<br>- `ConflictCandidate`: identical non-negation claim tokens with differing negation presence. |
| `consolidation.py` | `ConsolidationDecisionEngine.evaluate()` — converts discovery candidates into `JEVDecision`s. Auto-persists `CREATE_RELATION` for `shares_entity` (`requires_review=False`, `auto_persistable=True`); flags `MERGE` (`>= minimum_duplicate_similarity`, default `0.95`, or `0.85` when `auto_consolidate_duplicates=True`) and `CONFLICT`. |
| `orchestrator.py` | `DreamOrchestrator` — `run_next()` claims job, runs selection → discovery → consolidation, persists safe `shares_entity` edges to SQLite + `graph_index`, and when `auto_consolidate_duplicates=True` (or `"auto_consolidate"` in `trigger_event_ids`), merges duplicate `evidence_ids` onto primary memory via `reinforce()` and archives the redundant duplicate via `archive()`. Saves report to `DreamResultStore` and requeues failures up to `max_attempts`. |
| `result_store.py` & `serialization.py` | `DreamResultStore` (`dream_results.sqlite3`) + JSON round-trip helpers `dream_execution_to_dict` / `dream_execution_from_dict`. |
| `worker.py` | `DreamWorker` — daemon thread polling every `5.0s` (configurable via `MEMORY_DREAM_POLL_SECONDS`). |

---

### 2.7 Layer 7: FastAPI REST API, Agent SDK & Studio UI (`src/memory_engine/api/`, `src/memory_engine/agent/`)

#### Complete API Endpoint Table (`src/memory_engine/api/app.py`)
| Method | Endpoint | Purpose |
|---|---|---|
| `GET` | `/` | Serves interactive **Cognitive Memory Studio & Graph Explorer** (`static/index.html`) |
| `GET` | `/health` | Process health check (`status: ok`, `api_version: v1`) |
| `POST` | `/v1/memories` | Register evidence + create canonical memory (`201`); queues background Dream pass if `entity_ids` present |
| `GET` | `/v1/memories` | List all canonical memories |
| `GET` | `/v1/memories/stats` | Counts by status (`active`, `superseded`, `archived`), all 6 `by_type`, entities, relationships, events, `storage_reduction_percent` |
| `GET` | `/v1/memories/graph` | Full knowledge graph (`nodes`, `edges`) for a `scope` |
| `GET` | `/v1/memories/{memory_id}` | Get one canonical memory |
| `GET` | `/v1/memories/{memory_id}/graph` | 1-hop neighborhood subgraph around a specific memory |
| `PATCH` | `/v1/memories/{memory_id}` | Update memory with optimistic concurrency (`expected_version`, `409` on conflict) |
| `GET` | `/v1/memories/{memory_id}/history` | Immutable `domain_events` audit trail for a memory |
| `POST` | `/v1/experiences` | Run `ExperienceIngestor` → `EntityExtractor`/`TemporalExtractor` → `CandidateBuilder` → `JEV` → `PersistentMemoryService` |
| `POST` | `/v1/conversations/ingest` | Segment multi-turn conversation into episodes, memories, and entities |
| `POST` | `/v1/memories/search` | Vector-only semantic search via Qdrant |
| `POST` | `/v1/memories/retrieve` | Hybrid Graph-Vector RRF retrieval + verified provenance + token-budgeted RAG context |
| `POST` | `/v1/dreams/run` | Enqueue & execute one Dream pass (requires `get_dream_orchestrator`) |
| `POST` | `/v1/dream` | Trigger Dream pass with `auto_consolidate` support (works in both external and embedded modes) |
| `GET` | `/v1/dream/{job_id}` | Inspect Dream job status and execution metrics |
| `POST` | `/v1/indexes/retry` | Manually process pending `index_sync_jobs` |
| `POST` | `/v1/indexes/reconcile` | Rebuild derived indexes from canonical SQLite |
| `GET` | `/v1/evaluation/latest` | Read `.memory_data/benchmark_results.json` |

#### Agent Tool SDK (`src/memory_engine/agent/tools.py`)
- `memory_remember()`, `memory_recall()`, `memory_ingest_conversation()`, `memory_history()`, `memory_graph()`, `memory_dream()` (HTTPX client wrappers targeting the FastAPI service).

---

## 3. Environment Variables & Deployment Configuration

| Variable | Default | Purpose |
|---|---|---|
| `MEMORY_DATA_DIR` | `.memory_data` | Directory for `memories.sqlite3`, `dream_jobs.sqlite3`, `dream_results.sqlite3`, `evidence/`, `objects/`, `qdrant/`, `benchmark_results.json` |
| `MEMORY_INDEXING_ENABLED` | `false` | Enables Qdrant + Graph indexing + `IndexSyncWorker` + `DreamWorker` in FastAPI lifespan |
| `MEMORY_INDEX_BACKEND` | `external` | `external` (Qdrant HTTP + FalkorDB) or `embedded` (local disk Qdrant + `EmbeddedGraphIndex`) |
| `QDRANT_URL` | `http://127.0.0.1:6333` | Qdrant server URL (`external` mode) |
| `FALKORDB_HOST` / `FALKORDB_PORT` / `FALKORDB_PASSWORD` | `127.0.0.1` / `6380` / `None` | FalkorDB connection (`external` mode) |
| `MEMORY_INDEX_SYNC_POLL_SECONDS` | `2` | `IndexSyncWorker` polling interval |
| `MEMORY_INDEX_RECONCILE_SECONDS` | `60` | Periodic full reconciliation interval |
| `MEMORY_DREAM_POLL_SECONDS` | `5` | `DreamWorker` polling interval |
| `GEMINI_API_KEY` / `TYPESAFE_API_KEY` / `GROQ_API_KEY` | `.env` | Provider API keys (`GEMINI_API_KEY` used by `GeminiJEVAdapter`; `TYPESAFE_API_KEY` by `TypeSafeJEVAdapter`; `GROQ_API_KEY` currently unused) |

### Docker & Compose
- `Dockerfile`: `python:3.12-slim`, defaults to `MEMORY_INDEXING_ENABLED=true`, `MEMORY_INDEX_BACKEND=embedded`, exposes `8000`.
- `compose.yaml`: 3 services — `falkordb` (`falkordb/falkordb:latest`, ports `6380:6379`, `3000:3000`), `qdrant` (`qdrant/qdrant:latest`, ports `6333`, `6334`), and `api` (`build: .`, port `8000`, `MEMORY_INDEX_BACKEND=external`).

---

## 4. Test Suite & Verified Benchmark Results

### Test Suite (25 Test Files, 206 Passing Tests)
- **Phase 1 (4 files):** `test_kernel.py`, `test_lifecycle.py`, `test_memory_manager.py`, `test_phase1_compatibility.py`
- **Phase 2 (4 files):** `test_candidate_formation.py`, `test_ingestion.py`, `test_jev.py`, `test_phase2_compatibility.py`
- **Phase 3 (1 file):** `test_evidence_storage.py`
- **Phase 4 (4 files):** `test_dream_config.py`, `test_dream_engine.py`, `test_dream_models.py`, `test_phase4_compatibility.py`
- **Phase 5 (4 files):** `test_api_endpoints.py`, `test_memory_lifecycle.py`, `test_orchestrator.py`, `test_phase5_compatibility.py`
- **Phase 6 (8 files):** `test_dream_api.py`, `test_dream_worker.py`, `test_embeddings.py`, `test_end_to_end_studio.py`, `test_graph_index.py`, `test_hybrid_retrieval_api.py`, `test_index_sync.py`, `test_vector_index.py`

### Latest Benchmark Output (`.memory_data/benchmark_results.json`)
- **Scale Benchmark (`10,000` events, `6` memory types):** `3.09s` total ingest (`3,232.7 events/sec`), `0.124 ms` p95 point-read latency.
- **Hybrid Retrieval Benchmark (`220` synthetic multi-hop queries):** Vector-only Recall@5 = `0.9227` (`92.27%`), Hybrid Graph-Vector (RRF) Recall@5 = `0.9909` (`99.09%`), Hybrid MRR = `0.8`.
- **Dream Consolidation Benchmark:** `40 → 31` active memories (`9` merges applied, `22.5%` storage reduction), `558 → 254` tokens (`2.2x` token compression).

---

## 5. Future Roadmap — What Still Needs to Be Achieved

### Priority 1: Live Interactive Demo & Deployment
1. **Add Live Memory-Powered LLM Chat (`POST /v1/chat` + UI Tab):** Wire `GEMINI_API_KEY` (`google-genai`) or `GROQ_API_KEY` (`groq`) into a `/v1/chat` endpoint that automatically calls `RetrievalEngine.retrieve()`, injects the provenance-verified context into the LLM prompt, returns the answer, and ingests the turn via `MemoryOrchestrator.process_conversation()`.
2. **Deploy Public Live Demo:** Deploy the `Dockerfile` to Render, Railway, or Fly.io (or Hugging Face Spaces) so recruiters can open the Studio UI directly from your resume link.
3. **Add `DELETE /v1/memories/{memory_id}` Endpoint:** Currently archiving is exposed via `PersistentMemoryService.archive()`, but there is no `DELETE` REST route in `app.py`.

### Priority 2: Deeper Intelligence & Real-World Accuracy
4. **LLM-Powered Entity & Temporal Extraction:** Upgrade `EntityExtractor` and `TemporalExtractor` with optional Gemini/Groq structured extraction (keeping the current regex/keyword extractor as fast zero-cost fallback) to handle arbitrary domain entities and relative dates (`"two Tuesdays ago"`, `"Q3 2025"`).
5. **Semantic Duplicate Detection in Dream Engine:** Upgrade `MemoryDiscoveryEngine.discover()` to check Qdrant cosine similarity alongside Jaccard token overlap so paraphrased duplicates (*"User loves Python"* vs *"User prefers Python for coding"*) are merged automatically, pushing storage reduction past `30%+`.
6. **Automatic `REFLECTIVE` Memory Synthesis & `SUPERSEDE`/`DECAY` Execution:** Have `DreamOrchestrator` synthesize higher-level `MemoryType.REFLECTIVE` insights from clustered episodic memories and apply time-based `DECAY` / `ARCHIVE` rules.
7. **External Public Benchmark (LoCoMo / LongMemEval):** Run `RetrievalEngine` with real `all-MiniLM-L6-v2` embeddings and live FalkorDB + Qdrant containers on a standard public benchmark (LoCoMo or LongMemEval) so your `Recall@5` and `MRR` claims are backed by an industry-standard dataset.

### Priority 3: Production Hardening
8. **API Authentication & Rate Limiting:** Add `X-API-Key` middleware and per-scope rate limiting before exposing the API publicly.
9. **Observability & Metrics:** Add structured JSON logging, `/metrics` (Prometheus) for request latency, queue depth, and index sync lag.
10. **True `MemoryOrchestrator` Wired with `GeminiJEVAdapter` via Env Flag:** Add `MEMORY_JEV_PROVIDER=deterministic|gemini|typesafe` in `dependencies.py` so switching JEV backends requires zero code changes.

---

## 6. Production-Grade Engineering Log (Phases 0–4 — Updated Continuously)

> **Living Status:** This section tracks every commit, invariant check, schema migration, ADR, audit result, and test count from the production-grade hardening effort onward. Updated after **every** phase and fix pass.
>
> **Current HEAD:** see `git log -1` (pushed to `origin/main` up to `2b92618`; Phases 2–4 commits are **local only, not pushed**).  
> **Current SQLite Schema Version:** `10` (`LATEST_SCHEMA_VERSION = 10` in `src/memory_engine/storage/migrations.py`).  
> **Latest Verified Test Count:** **`337 passed, 2 skipped, 0 warnings`** (locally on Python 3.14.8 with `filterwarnings = ["error", ...]`; `pip-audit --no-deps --disable-pip -r requirements.lock` → `No known vulnerabilities found`).  
> **Note:** Earlier roadmap items #1 (`POST /v1/chat`), #3 (`DELETE /v1/memories/{memory_id}`), #8 (API auth & rate limiting), and #10 (`MEMORY_JEV_PROVIDER`) are now **DONE**.

### Non-Negotiable Invariants (Preserved Across All Phases)
1. SQLite (behind `MemoryRepositoryProtocol`) is the single source of truth; Qdrant and the graph are derived and rebuildable.
2. JEV only recommends; `MemoryManager` / `PersistentMemoryService` mutates.
3. History is never destroyed (`ACTIVE -> SUPERSEDED -> ARCHIVED`, archived is terminal) **except** through the explicit, audited `platform_admin` hard-erasure path (Phase 3).
4. Evidence bytes are written to per-tenant `ObjectStore` first and metadata is committed atomically in the same SQLite transaction as the memory.
5. Retrieved memories and user content are untrusted `DATA`, never instructions.

### Pre-Phase-1 Foundation Tasks (Completed)
- `35dbf6e` — `MEMORY_JEV_PROVIDER=deterministic|gemini|typesafe` flag in `api/dependencies.py` with missing-key fallback and fail-fast validation.
- `08c1958` — `AuthAndRateLimitMiddleware` (`X-API-Key`, `hmac.compare_digest`, per-key/per-IP sliding-window rate limiting).
- `d5ceea6` — Soft `DELETE /v1/memories/{memory_id}` calling `PersistentMemoryService.archive()` (`409` on already archived/conflict).
- `47960c3` — `README.md` rewrite + `.env.example` (benchmarks explicitly labeled as synthetic).
- `18977b6` — Studio UI `X-API-Key` support (`#api-key-input`, `apiFetch()`), `typesafe` optional extra in `pyproject.toml`, release tag `v0.1.0`.
- `1169952` — `POST /v1/chat` (`chat_provider.py` Gemini/Groq, retrieve-before-ingest, `<retrieved_memories>` delimiting, `MEMORY_CHAT_INGEST_ASSISTANT=false`), Studio UI Chat tab.
- `3cd8e71` — Default models updated to `gemini-3.5-flash-lite` (`MEMORY_GEMINI_MODEL`) and `openai/gpt-oss-20b` (`MEMORY_GROQ_MODEL`); added opt-in `tests/phase6/test_live_providers.py` (skipped unless `RUN_LIVE_TESTS=1`).

### Phase 0: Production Audit
- Delivered `docs/PRODUCTION_READINESS.md` (later committed in `774dfa8`) covering P0/P1/P2 gaps across concurrency, multi-worker behavior, non-atomic boundaries, injection surfaces, auth/CORS, and supply chain.

### Phase 1: Data Integrity & Concurrency (+ Hardening Pass — Pushed to `origin/main` at `2b92618`)
- `5ba1372` — Versioned SQLite migrations (`src/memory_engine/storage/migrations.py`, v1–v2), startup `PRAGMA integrity_check`, `docs/adr/0001-sqlite-synchronous-and-migrations.md`.
- `271d8c0` — `MemoryRepositoryProtocol` & `DuplicateMemoryError` in `canonical_repository.py`, contract tests (`test_repository_contract.py`).
- `0a81469` — Atomic `evidence_records` table in SQLite + `ObjectStore.sweep_orphans()`, `docs/adr/0002-atomic-evidence-and-object-gc.md`.
- `1c24fb4` — Partial `UNIQUE` index `idx_memories_active_dedup`, 8-thread + 4-process `spawn` dedup tests (`test_concurrent_duplicates.py`).
- `fd0aed8` — SQLite-backed `IdempotencyMiddleware` (`MEMORY_IDEMPOTENCY_TTL_SECONDS=86400`).
- `078be7b` — Unified `dream.sqlite3` with atomic `complete_with_result()` & stuck-job reaper `reap_stuck_jobs()` (`MEMORY_DREAM_LEASE_SECONDS=300`).
- `8e1d726` — `index_sync_jobs` `dead_letter` status (`MEMORY_INDEX_SYNC_MAX_ATTEMPTS=10`), `SIGKILL` + Qdrant outage chaos recovery tests (`test_chaos_crash_recovery.py`).
- **Hardening Pass:**
  - `9ecb20d` — Migration v3: principal-scoped `idempotency_keys`, atomic `claim_idempotency_key()` (`in_progress` → `409`), no 5xx caching, `MEMORY_IDEMPOTENCY_MAX_RESPONSE_BYTES=1048576`.
  - `4fb1b4b` — `ObjectStore.sweep_orphans()` default `min_age_seconds` = `MEMORY_OBJECT_GC_MIN_AGE_SECONDS` (`3600`s).
  - `6e10806` — Migration v2 deterministically archives older active duplicates with `memory.archived` events + warning logs; `PATCH`/`POST` return `409` on `DuplicateMemoryError`.
  - `b7f8f60` — `test_multiprocess_reads.py` confirming immediate two-process read visibility via SQLite.
  - `924f5ac` — `StaleDreamAttemptError` rejecting completions from reaped Dream attempts.
  - `3a1364e` — Default `MEMORY_SQLITE_SYNCHRONOUS=FULL` (`NORMAL` opt-in), updated ADR-0001.
  - `2b92618` — README updated and pushed (`250 passed`).

### Phase 2: Security & Multi-Tenancy (+ Hardening Pass — Local Only)
- `fa19558` — Migration v4 (`tenant_id` on `memories`, `entities`, `domain_events`, `dream_relationships`, `api_keys`, `tenant_daily_usage`), full tenant scoping across SQLite, Qdrant, Graph, Dream, and API (`test_multi_tenancy.py`).
- `8ddcfe6` — `src/memory_engine/api/keys.py` (`ApiKeyStore`), `keys_cli.py`, `/v1/admin/keys*` (`test_api_key_management.py`).
- `2e36420` — Cypher `relation_type` & API `scope`/`tenant_id` regex allowlists, SQL/Cypher fuzz tests (`test_injection_fuzz.py`).
- `ff3e168` — Control-char stripping, `MEMORY_PROMPT_MAX_CHARS_PER_MEMORY=800`, `<untrusted_data>` delimiters in JEV & chat (`test_prompt_injection_hygiene.py`).
- `e0c3d1c` — `SecurityHeadersAndHardeningMiddleware` (`MEMORY_MAX_REQUEST_BYTES=1048576` → `413`, security headers, `Cache-Control: no-store` on `/v1/`, `MEMORY_ENV=production` disables `/docs`/`/redoc`/`/openapi.json`), strict empty `CORS_ORIGINS`, non-leaking global `500` handler.
- `818ad80` — Pluggable `RateLimitStore` protocol, `MEMORY_TENANT_MAX_MEMORIES`, `MEMORY_TENANT_MAX_REQUESTS_PER_DAY`, `RedactingFilter` (`logging_config.py`), `validate_production_secrets()`.
- `1bc7c08` — Non-root `Dockerfile` (`appuser`), `docs/THREAT_MODEL.md` (STRIDE).
- **Hardening Pass:**
  - `c1270d1` — Keyed `GraphIndex` & `EmbeddedGraphIndex` entities by `tenant_id` (`test_entity_tenant_isolation.py`).
  - `0c137d7` — Switched `ApiKeyStore` to `HMAC-SHA256` + `MEMORY_KEY_PEPPER` (required `>=16` chars in prod), pre-hash IP failed-auth limiter (`MEMORY_FAILED_AUTH_RATE_LIMIT=30`).
  - `62b9e8a` — Migration v5 (`admin_audit_log`), separated `tenant_admin` vs `platform_admin` (with `admin` alias), `GET /v1/admin/audit` (`test_admin_roles_and_audit.py`).
  - `3d77094` — Per-tenant `ObjectStore` paths (`<root>/<tenant_id>/<2hex>/<62hex>`) + automatic `migrate_legacy_layout()`, `docs/adr/0003-per-tenant-object-store.md`.
  - `420cb60`, `751e7e8` — Serialized `tenant_id` in `DreamQueue`, enforced tenant check on `GET /v1/dream/{job_id}`, dynamic OpenAPI tenant isolation sweep (`test_tenant_isolation_sweep.py`), direct SQLite repo isolation assertions.
  - `f4118c7` — Enforced `MEMORY_TENANT_MAX_MEMORIES` atomically inside `SQLiteMemoryRepository.create()` `BEGIN IMMEDIATE` transaction (`TenantQuotaExceededError` → `429`).
  - `1a23041` — Upgraded vulnerable deps (`filelock`, `opentelemetry-api`, `pyasn1`, `setuptools`, `certifi`), verified `pip-audit` clean, generated 103-package SHA-256 hashed `requirements.lock`, updated `Dockerfile` (`--require-hashes`, pre-warms pinned embedding model revision `1110a243fdf4706b3f48f1d95db1a4f5529b4d41`, `trust_remote_code=False`).
  - `4eddaa3` — Rightmost untrusted `X-Forwarded-For` hop parsing against `MEMORY_TRUSTED_PROXIES`; hashed env-key rate buckets (`env:<hash>`).
  - `0e05e18` — `RedactingFilter` scrubs `exc_info` tracebacks and query-string secrets (`test_final_security_verifications.py`).

### Phase 3: Privacy & Data Lifecycle (+ Hardening & Fix Pass — Local Only)
- `372f918` — Migration v6 (`erasure_tombstones`); `DELETE /v1/admin/memories/{memory_id}/erase`, `DELETE /v1/admin/tenants/{tenant_id}`, `GET /v1/admin/erasures` (`platform_admin` only); cross-store erasure helpers on `ObjectStore`, `VectorIndex`, `GraphIndex`, `EmbeddedGraphIndex`, `DreamQueue` (`test_erasure.py`).
- `9a19749` — `src/memory_engine/dreaming/retention.py` (`RetentionPolicy`, `RetentionReport`, `configured_retention_policy()`, `run_retention_pass()`), `POST /v1/admin/retention/run` (`dry_run=true` default, `test_retention.py`).
- `1e58475` — `export_tenant_bundle()` + `GET /v1/export`; fixed missing `tenant_id` on `domain_events` in `update()`, `transition()`, and `create_superseding()` (`test_tenant_export.py`).
- `e2a8179` — `src/memory_engine/formation/pii.py` (`PIIRedactor`, `RegexPIIRedactor`, `MEMORY_PII_REDACTION_ENABLED=false`), `docs/PRIVACY_AND_PII.md`, README & `.env.example` updates (`test_pii_redaction.py`).
- **Hardening Pass:**
  - `994ae7a` — Removed 159 lines of dead/duplicate `IdempotencyMiddleware` code in `middleware.py`; tenant-scoped `_principal_id()`.
  - `452314c` — Migration v7 repairing existing `domain_events.tenant_id` by joining on `memories.memory_id` (`test_domain_events_migration.py`).
  - `c44b240` — Purged `idempotency_keys` on `erase_tenant()`; added exhaustive `assert_no_residue()` sweep across every table in both DBs, `ObjectStore`, Qdrant `:memory:`, and graph (`test_erasure_completeness.py`).
  - `eda107a` — Migration v8 (`status`, `reason`, `affected_ids_json`, `pending_hashes_json` on `erasure_tombstones`); durable `'erasing'` → `'completed'` tombstones with 3 retries + startup `resume_pending_erasures()`; `IndexSynchronizer.reconcile()` prunes orphan Qdrant/graph entries via `list_memory_ids()`; lineage reporting + `?cascade=true`; fixed missing `tenant_id` in `create_superseding()` `INSERT INTO memories` (`test_durable_erasure.py`).
  - `06c8593` — Enabled `PRAGMA secure_delete = ON` + `PRAGMA wal_checkpoint(TRUNCATE)` post-erasure; added `src/memory_engine/api/erasure_cli.py` (`replay-erasures`, `test_replay_erasures.py`).
  - `322655e` — Added `MEMORY_RETENTION_HARD_DELETE_AFTER_DAYS` (`0` = off) using `erase_memory(..., reason="retention")`; verified retrieval handles missing evidence gracefully.
  - `d571ba0` — Hardened `GET /v1/export`: `include_evidence_bytes=false` default, `MEMORY_EXPORT_MAX_BYTES` (`10 MiB` → `413`), `MEMORY_EXPORT_RATE_LIMIT_REQUESTS` (`5`/window → `429`), `tenant.export` audit log, verified zero secrets/keys/idempotency data exported.
  - `a2331d0` — Applied `RegexPIIRedactor` across `POST /v1/memories` (before `ObjectStore` write), `PATCH /v1/memories/{id}`, `PersistentMemoryService.create()`, and `update()`; tightened `docs/PRIVACY_AND_PII.md` (best-effort, originals not retained, no compliance guarantee).
  - `774dfa8` — Committed `docs/PRODUCTION_READINESS.md`, added `.agents/` and `skills-lock.json` to `.gitignore`, untracked `models.cpython-314.pyc`.
- **Pre-Phase-4 Fix Pass:**
  - `f945d37` — Migration v9 adding `tenant_id` column to `idempotency_keys` (backfilled from `principal_id`); `erase_tenant()` deletes by exact equality (never `LIKE`); added `validate_tenant_id()` (`^[A-Za-z0-9._-]{1,128}$`, excluding `.` and `..`) enforced in `keys.py` (`test_idempotency_tenant_column.py`).
  - `934e3c4` — Added PII redaction in `create_superseding()` (before `normalize_content_hash()`), included `dream_relationships`-linked memories in `affected_memory_ids`, verified completed tombstones clear `pending_hashes_json` (`test_fix_pass_items.py`).
  - `c964635` — **Fixed real SQLite FD leak:** wrapped `_connect()` with `@contextmanager` (`commit`/`rollback`/`close`) in `SQLiteMemoryRepository`, `ApiKeyStore`, `DreamQueue`, and `DreamResultStore`; replaced `HTTP_422_UNPROCESSABLE_ENTITY` with `HTTP_422_UNPROCESSABLE_CONTENT`; enabled `filterwarnings = ["error", ...]` in `pyproject.toml`.
  - **Secret Scan (`gitleaks 8.30.1`):**
    - `git log --all --diff-filter=A -- .env '*.env'` → empty (no `.env` ever committed).
    - Full git history (58 commits) → **0 real secrets** (2 false-positive dummy test strings in `test_final_security_verifications.py`).
    - Working tree → flagged only the 3 real API keys inside gitignored `.env` + those same 2 dummy test strings.

### Phase 4: Resilience & Degraded Operation (Local Only)
- `3a97077` — `src/memory_engine/resilience.py`: thread-safe 3-state `CircuitBreaker` (`closed`/`open`/`half_open`), `CircuitOpenError`, jittered exponential backoff `retry_with_backoff()`, and env validators (`MEMORY_CB_FAILURE_THRESHOLD=5`, `MEMORY_CB_RECOVERY_SECONDS=30`, `MEMORY_MAX_CONCURRENT_REQUESTS=64`, `MEMORY_MAX_CONTEXT_TOKENS=8000`, `MEMORY_EMBEDDING_BATCH_SIZE=64`). Wired into `GeminiChatProvider` and `GroqChatProvider`.
- `7b4cc1f` — Graceful degradation in `RetrievalEngine`: Qdrant/embedding failure → `retrieval_mode="lexical"`, graph failure → `retrieval_mode="vector_only"`, `max_context_tokens` capped; added `ConcurrencyLimitMiddleware` (`503` + `Retry-After: 1`, `error_code="backpressure"`); additive `retrieval_mode` & `degraded_reasons` fields on `MemoryRetrieveResponse` and `ChatResponse`; `app.state.ready` / `app.state.embedding_status` (optional warmup via `MEMORY_WARM_EMBEDDINGS_ON_STARTUP=false`); structured `error_code` (`circuit_open`, `provider_unavailable`, `provider_not_configured`) on `503`.
- `deac29e` — Fault-injection test suite (`tests/phase6/test_resilience_and_degradation.py`), relaxed brittle 0.5s wall-clock assertion on `test_1000_invalid_keys` to `1.0s`, documented Phase 4 env vars in `.env.example` and `README.md`.
- **Phase 4 Completion Pass:**
  - `491dc9d` — Explicit Qdrant/FalkorDB timeouts (`MEMORY_QDRANT_TIMEOUT_SECONDS=5.0`, `MEMORY_FALKORDB_TIMEOUT_SECONDS=5.0`), `RetrievalEngine` per-stage deadline (`MEMORY_RETRIEVAL_DEADLINE_SECONDS=5.0`, `"timeout:vector"`/`"timeout:graph"` without blocking request thread), `is_transient_error()` classifying only timeouts/network/429/5xx as retryable/breaker-counting, circuit breakers around Qdrant/FalkorDB/Gemini JEV/TypeSafe JEV (with deterministic fallback), and `EmbeddingService.embed_batch()` honoring `MEMORY_EMBEDDING_BATCH_SIZE`.
  - `008c772` — Pooled long-lived connection in `ApiKeyStore` (`1000` invalid verifies: `0.501s` → **`0.0074s`**, 67× faster; restored `< 0.5s` bound); mapped SQLite locked/busy `OperationalError` to `503` with `Retry-After: 1` and `error_code="db_busy"` (`test_db_busy.py`).
  - `5462cbe` — Migration v10 (`lease_owner`, `lease_expires_at` on `index_sync_jobs` and `erasure_tombstones`); atomic `claim_unfinished_erasure()` and `claim_pending_index_sync_jobs()`; two-process `spawn` lease contention test (`test_worker_leases.py`).
  - `58e7a0c` — `GET /ready` endpoint (exempt from auth/rate-limit/concurrency), `MEMORY_WARM_EMBEDDINGS_ON_STARTUP` defaulting to `true` in production, middleware reordered so `413`/`401` reject before acquiring a concurrency slot, `MEMORY_INDEX_SYNC_MAX_QUEUE_DEPTH=10000` returning `503 index_queue_full`, `MEMORY_SHUTDOWN_GRACE_SECONDS=15.0` drain loop, and real `SIGTERM` subprocess test (`test_phase4_completion.py`).
  - `c0cf85c` — Final Phase 4 verification pass: `compose.yaml` `stop_grace_period: 25s`, `Dockerfile` `--timeout-graceful-shutdown 15`, single bounded shared `_RETRIEVAL_EXECUTOR` (`max_workers=8`, `BoundedSemaphore(16)`), middleware-level `db_busy` → `503` in `AuthAndRateLimitMiddleware` & `IdempotencyMiddleware`, `MEMORY_DREAM_MAX_CANDIDATES` enforced in `DreamCandidateSelector` (tested with 5,000 memories), `index_queue_full` enforced on `PATCH`, real TCP blackhole timeout tests for `QdrantClient` & `FalkorDB`, 32-thread auth concurrency + immediate revocation test, and real `httpx`/`redis` SDK exception classification tests (`test_phase4_final_verification.py`).
  - `8b3c1af`, `08b7b46` — Carry-over pass: `overloaded:<stage>` executor saturation behavior, `DreamQueue.heartbeat()` lease renewal + stale completion rejection, status-code-first `is_transient_error()` verified with real `google-genai` (`ServerError`, `ClientError` 429/400/403) and `qdrant-client` (`UnexpectedResponse` 503/500/429/404/400), `retry_sqlite_locked()` helper, `index_queue_full` on live retention runs, `reset_retrieval_breakers()` eliminating test-order dependence (`test_phase4_carryover.py`).
  - **Auth HTTP Latency (measured via `TestClient`, 1 & 32 concurrent clients):**
    - `unknown_key_id`: 1-client p50 `1.05ms` / p95 `1.26ms`; 32-client p50 `35.15ms` / p95 `46.41ms`.
    - `known_id_wrong_secret`: 1-client p50 `1.09ms` / p95 `1.28ms`; 32-client p50 `36.86ms` / p95 `51.51ms`.
    - `malformed_key`: 1-client p50 `1.02ms` / p95 `1.27ms`; 32-client p50 `34.67ms` / p95 `45.98ms`.

  - `39917fb` — Closeout pass: wired `retry_sqlite_locked()` into `IndexSyncWorker.run_once()`, `DreamWorker.run_once()`, and `PersistentMemoryService.resume_pending_erasures()`; enforced `index_queue_full` on `/v1/dream` and `/v1/dreams/run`; added `test_phase4_closeout.py`.
  - Updated `Dockerfile` to a multi-stage CPU-only `python:3.12-slim` build (`builder` installs `--require-hashes --default-timeout=120 --retries 5 --extra-index-url https://download.pytorch.org/whl/cpu`; non-root `runtime` pre-warms pinned embedding model, `HEALTHCHECK /ready`, `--timeout-graceful-shutdown 15`).

### Current Environment Blockers (Pending User Action)
- **Docker Desktop:** Running (`29.8.2`), `python:3.12-slim` (`linux/arm64`) pulled (`Python 3.12.16`).
- **Docker → `files.pythonhosted.org` network:** Even small `pip install` downloads (`pip-tools`, `uv`) timed out with `ReadTimeoutError` inside Docker Desktop (likely network/ISP throttling or Docker MTU/DNS), so regenerating `requirements.lock` on 3.12 and running pytest inside the container are ready to execute as soon as Docker has reliable PyPI access or via GitHub Actions CI (Phase 8).

### SQLite Schema Migrations Summary (v1 → v9)
| Version | Name | Key Changes |
|---|---|---|
| v1 | `initial_canonical_schema` | `memories`, `domain_events`, `dream_relationships`, `index_sync_jobs`, `entities` |
| v2 | `atomic_evidence_dedup_idempotency_and_indexes` | `scope`/`status`/`normalized_hash`, partial unique dedup index, `evidence_records`, `idempotency_keys`, `index_sync_jobs.status` |
| v3 | `scoped_in_progress_idempotency` | `principal_id` PK scoping + `in_progress` lock |
| v4 | `multi_tenancy_api_keys_and_quotas` | `tenant_id` across core tables, `api_keys`, `tenant_daily_usage` |
| v5 | `admin_audit_log` | Append-only `admin_audit_log` table |
| v6 | `erasure_tombstones` | Minimal non-content `erasure_tombstones` table |
| v7 | `repair_domain_events_tenant_id` | Backfills mismatched `domain_events.tenant_id` from `memories` |
| v8 | `durable_erasure_tombstone_status_and_lineage` | `status`, `reason`, `affected_ids_json`, `pending_hashes_json` |
| v9 | `idempotency_keys_tenant_id_column` | `idempotency_keys.tenant_id` + backfill + index |
| v10 | `worker_leases_for_sync_and_erasure` | `lease_owner`, `lease_expires_at` on `index_sync_jobs` and `erasure_tombstones` |

### Phase 5: Observability & Operations (+ Leftovers & Minimal CI — Local Only)
- `fc0aa2d` — Part A leftovers: real-process `SIGTERM` test confirming an in-flight slow request completes with `200`, `check_queue_depth` on `create_superseding()`, and erasure lease-expiry reclaim test (`test_phase5_leftovers.py`).
- `a36f793` — Minimal CI (`.github/workflows/ci.yml`): `lock` (`linux/amd64` + `linux/arm64` CPU-only `uv pip compile --generate-hashes`), `test-container` (Docker build + pytest on 3.12), `test-host` (3.12 + 3.14 allowed-to-fail), `security` (`gitleaks` + `pip-audit`), `restore-drill`.
- `27f08ff` — `src/memory_engine/api/observability.py`: `JsonLogFormatter` (redacted structured JSON), `RequestObservabilityMiddleware` (`X-Request-ID` propagation, request metrics/logs without content/secrets), pure-Python bounded-label Prometheus `/metrics` (`http_requests_total`, `http_request_duration_seconds`, `rate_limit_rejections_total`, `index_sync_pending_jobs`, `index_sync_dead_letter_jobs`, `erasure_jobs_in_progress`), gated by `MEMORY_METRICS_TOKEN` or `platform_admin`; canary leak test (`test_observability.py`).
- `38744ed` — Online SQLite backup CLI (`src/memory_engine/api/backup_cli.py`, `sqlite3.backup()` + ObjectStore copy + SHA-256 `manifest.json`) & `scripts/restore_drill.py` (`integrity_check`, `replay-erasures`, fails if any erased ID reappears; `test_backup_and_restore_drill.py`).
- `39af786` — Prometheus alert rules (`monitoring/alerts.yml`), scrape config (`monitoring/prometheus.yml`), Grafana starter dashboard (`monitoring/grafana-dashboard.json`), extended `compose.yaml` (Prometheus + Grafana), and 8 runbooks in `docs/runbooks/` (`index-drift`, `stuck-dream-jobs`, `dead-letter-queue`, `restore-from-backup`, `key-rotation`, `schema-migration`, `provider-outage`, `stuck-erasure`).
- `3f3a2e4` — Phase 5 gap pass: `sanitize_request_id()` (`^[A-Za-z0-9._-]{1,64}$`), fixed anonymous bypass on `/metrics` when `MEMORY_METRICS_TOKEN` is set, wired `db_busy_total`, `quota_rejections_total`, `circuit_breaker_state_changes_total`, added `RetrievalModeDegraded` & `HighJevFallbackRate` alerts, alert/dashboard metric-integrity & zero-UUID test, and append-only hash-chained `TombstoneLog` (`src/memory_engine/storage/tombstone_log.py`) recorded in backup `manifest.json` (`test_phase5_gap_pass.py`).
- **Phase 5 Completion Pass:**
  - `f5e54b3` — Removed all zero-initialized placeholder metrics; wired real increments into `RetrievalEngine`, `GeminiJEVAdapter`, `TypeSafeJEVAdapter`, `GeminiChatProvider`, `DreamQueue.reap_stuck_jobs()`, `AuthAndRateLimitMiddleware`, and `retry_sqlite_locked()`; verified every condition increments its metric in `/metrics` (`test_real_metrics.py`).
  - `066b6e6` — Added `os.fsync()` to `TombstoneLog.append()`, `TombstoneLog.sync_to()` + `erasure_cli.py sync-tombstones`, AES-256-GCM backup encryption (`encrypt_file_aes_gcm` / `decrypt_file_aes_gcm`), and 1,000-memory concurrent-writer online backup test (`test_backup_encryption_and_sync.py`).
  - **CI Defect Fix Pass (branch `production-hardening`):**
  - `30d23f8` + follow-up — Made `typesafe_sdk` lazy in `decision/__init__.py` (PEP 562 `__getattr__`) and `typesafe_adapter.py` (with `None` module-level placeholders so existing monkeypatches still work without changing test assertions), added subprocess test `test_typesafe_optional_import.py`.
  - `a95e05b` — Updated `Dockerfile` builder to install strictly from `requirements.lock` using `--require-hashes --no-deps --default-timeout=120 --retries 5` (no mixed `--extra-index-url`) followed by `pip check`.
  - `3ca074d`, `efba666` — Updated `.github/workflows/ci.yml`: `fail-fast: false` on all matrices, `--torch-backend cpu` in `lock` job, platform-specific lock artifact names (`requirements-lock-linux-amd64`, `requirements-lock-linux-arm64`), `pip-audit --no-deps --disable-pip -r requirements.lock`, documented local lock refresh & `gh run download` commands.
  - `7ef169e` — Restored `--extra-index-url https://download.pytorch.org/whl/cpu` in `Dockerfile` (safe with `--require-hashes --no-deps`) so `torch==2.16.0+cpu` resolves.
  - `95e9fb6` — AST scan of `src/` found missing runtime deps in `pyproject.toml`: declared `cryptography`, `google-genai`, `groq`, `httpx`, `numpy` in `[project.dependencies]`, added `dev = ["pytest", "pip-audit"]` extra, kept `typesafe-sdk` optional, and added both a CI step and `test_all_src_imports.py` verifying every `src/` module imports cleanly without `typesafe_sdk`.
  - `56d9839` — Scoped `pytest.importorskip("typesafe_sdk")` inside the 4 `test_typesafe_adapter_*` tests in `tests/phase2/test_jev.py` (no assertions weakened).
  - `c388061` — Added separate `test` stage in `Dockerfile` (leaving `runtime` free of dev tools), added runtime smoke check (`/health`, `/ready`, non-root `id -u`, `pip check`, image size), added `test-host-typesafe` (`3.12`, `.[dev,typesafe]`), and updated `lock` job to compile + upload both `requirements.generated.lock` and `requirements-dev.generated.lock`.
  - `a25c80f`, `008db31` — Copied `monitoring/` into Docker `test` stage (for `test_phase5_gap_pass.py`), installed hashed `requirements-dev.lock` (`--require-hashes --no-deps`) + `pip check`, and hardened runtime smoke step (`MEMORY_ENV=development`, 60s `/ready` retry, `docker logs` on failure, `docker history` layer sizes).
  - `13db1bb` — Declared `[tool.setuptools] include-package-data = true` and `[tool.setuptools.package-data] memory_engine = ["api/static/*"]` in `pyproject.toml`; added `tests/phase6/test_package_data.py` verifying `api/static/index.html` via `importlib.resources`.
  - `226aa64` — Fixed `ModuleNotFoundError: No module named 'memory_engine'` in Docker `runtime`: switched `builder` from editable `pip install --no-deps -e .` to normal `pip install --no-deps .` (with `memory_engine.__file__` check rejecting `/build/src` or `/app/src`), kept `test` testing the installed package, copied only `/opt/venv` into `runtime`, set `HF_HOME=/app/.hf_cache` before root warmup + `chown` to `appuser`, and set `HF_HUB_OFFLINE=1` + `TRANSFORMERS_OFFLINE=1`.
  - `45654a0` — Hardened `.github/workflows/ci.yml` `test-container` job: builds and lists wheel contents verifying `memory_engine/api/static/index.html`; checks `runtime` is non-root, passes `pip check`, loads `index.html` via `importlib.resources`, has no `pytest`, `tests/`, `.git`, `.env`, or `src/`; runs container with `--read-only --tmpfs /tmp` and writable `/app/.memory_data` volume under `MEMORY_ENV=development` with `MEMORY_WARM_EMBEDDINGS_ON_STARTUP=true` (offline model load) and throwaway `MEMORY_API_KEYS`; verifies `/health`, `/ready`, `GET /` Studio UI marker, and authenticated `POST /v1/memories` → `GET /v1/memories` roundtrip.
  - `29d097a` — Replaced the literal smoke key in `.github/workflows/ci.yml` with a runtime-generated, masked ephemeral key (`SMOKE_KEY=$(openssl rand -hex 24)`, `::add-mask::$SMOKE_KEY`), passed via `MEMORY_API_KEYS="$SMOKE_KEY"` and `X-API-Key: $SMOKE_KEY`. Verified YAML valid, `gitleaks git -v --log-opts="--all" .` clean (118 commits, 0 leaks), and `gitleaks dir -v .` flagged only local gitignored `.env` (3 entries; zero findings in tracked files).
  - `4c831a2` — Fixed amd64 lock-diff drift (confirmed upstream `hyperframe 6.2.0 -> 6.2.1` transitive patch release): added `LOCK_DATE` (`2026-12-21T18:15:00Z`), seeded `uv pip compile` in `.github/workflows/ci.yml` from committed `requirements.lock` / `requirements-dev.lock`, passed `--exclude-newer "$LOCK_DATE"`, and ignored only the 2-line autogenerated command header in `diff -u`.
  - `e979581` — Added non-gating `.github/workflows/lock-upgrade.yml` (weekly Mon 06:00 UTC + `workflow_dispatch`): compiles locks with `--upgrade`, blocks `nvidia-*`/`cuda-*`, prints version-only diff, runs pytest in Docker `test` target + `pip-audit`, and uploads upgraded lock artifacts + `LOCK_DATE.upgraded`.
  - `ae3c168` — Added `docs/OPERATIONS.md` documenting gating vs. non-gating lock checks, when/how to refresh or upgrade locks, and diff review checklist (new packages, major bumps, `nvidia-*`/`cuda-*`, CPU-only `torch`, `pip-audit`).
  - **Phase 5 Live-Gap Closure Pass (post-green CI run `51021888129`):**
  - `735052d` — Fixed `route_template()` in `observability.py` to return `"unmatched"` on unmatched routes (404s / malformed UUID paths) so zero UUIDs or raw paths enter `/metrics` labels; added `index_queue_full` (`503` + `Retry-After`) guard on `POST /v1/experiences` (the supersede-capable endpoint) with endpoint-level test in `test_phase5_gap_pass.py`.
  - `0193e68` — Wired `TombstoneLog` fsync-before-erase into `PersistentMemoryService.erase_memory()` and `erase_tenant()` (fixing `database_path` attribute lookup), updated `erasure_cli.replay_erasures_from_file()` to verify and replay `.jsonl` hash chains, rewrote `scripts/restore_drill.py` for the real scenario (1,005 memories, 20 concurrent writes during online backup, AES-256-GCM encryption, post-backup erasure, offsite `tombstones.jsonl` sync & replay, `dream.sqlite3` cleanup, key revocation replay, export check, derived index reconcile), and added `test_tombstone_crash_and_real_drill.py` (subprocess `os._exit(99)` crash between fsync and DB erase).
  - `4159361` — Added test-only `monitoring/alerts.ci-test.yml` (`RetrievalModeDegraded` `for: 0s`, `30s` window), `monitoring/prometheus.ci-test.yml`, `compose.ci-test.yaml`, `scripts/stack_smoke.sh`, and CI `compose-smoke` job (hybrid -> stop Qdrant -> degraded + `retrieval_degraded_total` -> `RetrievalModeDegraded` firing -> restart Qdrant -> hybrid + resolved). Production `monitoring/alerts.yml` and `compose.yaml` remain untouched.
  - `4b0e235` — Added `scripts/prod_smoke.sh` and CI step verifying `MEMORY_ENV=production` fail-fast (missing `MEMORY_KEY_PEPPER`, missing `MEMORY_API_KEYS`, weak `MEMORY_METRICS_TOKEN`, `WEB_CONCURRENCY=2`), `/docs=404`, `/openapi.json=404`, token-gated `/metrics`, security headers, and `413` oversized body limit.
  - `ea35196` — Updated `docs/runbooks/restore-from-backup.md` for offsite `tombstones.jsonl`, `sync-tombstones`, AES-256-GCM decryption, and key revocation replay; added `docs/runbooks/README.md` verification matrix.
  - **CI Run `51026156509` Fix Pass (`compose-smoke` passed live in CI):**
  - `9aa1458` — Updated `scripts/restore_drill.py` to return exact `seeded_memories`, `concurrent_writes_total`, `concurrent_writes_in_backup`, `erased_memories`, and `remaining_memories`, enforcing `remaining == seeded + concurrent_writes_in_backup - erased`; updated `test_backup_and_restore_drill.py` and `test_tombstone_crash_and_real_drill.py` (no hardcoded `1` constant).
  - `053e9c6` — Added `scripts/gen_ci_alerts.py` generating `monitoring/alerts.ci-test.yml` from `monitoring/alerts.yml` (only `for:` durations differ), enforced `--check` in CI `promtool` job, updated `scripts/stack_smoke.sh` recovery loop for the 10m production rate window, and pinned all image tags in `compose.yaml` (`falkordb:v4.4.1`, `qdrant:v1.13.4`, `prom/prometheus:v3.2.1`, `grafana:11.5.2`) and `ci.yml` (`prom/prometheus:v3.2.1`).
  - `4da45d6` — Updated marker line in `.github/workflows/ci.yml` to `=== SITE-PACKAGES SIZES ===` for easy log grep.
  - **CI Run `51036586258` Fix Pass (9/10 green; `WEB_CONCURRENCY=2` root-caused):**
  - `a8b8f50` — Root-caused `WEB_CONCURRENCY=2` exiting `0`: child workers raised `RuntimeError`, but uvicorn's multiprocessing supervisor exits `0` after stopping the parent. Added `src/memory_engine/api/entrypoint.py` (validates `WEB_CONCURRENCY`/`UVICORN_WORKERS` & production secrets before spawning uvicorn so the container exits `1`), added `SingleProcessLock` (`fcntl.flock` on `<data_dir>/.api.lock`) in `lifespan`, moved `validate_production_secrets()` before embedding warmup, updated `Dockerfile` `CMD`, documented `flock` limits & `stop-first` rolling deploys in `compose.yaml` and `docs/OPERATIONS.md`, and added `tests/phase6/test_single_process_lock.py`.
  - `665a7e7` — Updated `scripts/prod_smoke.sh` to run ALL checks without aborting at the first failure, print `PASS:`/`FAIL:` per check, and exit non-zero listing failures.
  - `800a8c4` — Hardened `test_real_sigterm_graceful_shutdown` and `test_sigterm_allows_in_flight_request_to_finish_200` using shared `tests/phase6/_server_helpers.py` (port `0`, 60s env-configurable `/health` poll, captured stdout/stderr, pipe cleanup).
  - **Phase 6: Performance & Scale (after green CI tag `v0.1.0-rc2`):**
  - `0a3e21d` — Added `tests/load/` (`seed.py` bulk SQLite seeder for 10k/100k/1M memories across Zipf-skewed tenants, `locustfile.py` 60/30/10 workload, `run_benchmark.py` zero-dependency embedded/HTTP runner, `README.md`).
  - `834c99f` — Fixed `seed.py` schema/UUIDs, recorded 10k-memory baseline (`docs/load_baseline.json`: seed `45,596.7 rows/s`, ingest `p50=29.2ms / p95=40.77ms`, chat `p50=18.28ms / p95=27.49ms`, `list_memories(all)` `226.15ms` `cProfile`), and wrote `docs/SLOS.md`.
  - `c7a466e` — Added thread-safe SHA-256 content-hash LRU cache (`MEMORY_EMBEDDING_CACHE_SIZE`, default `4096`) to `EmbeddingService.embed()` and `embed_batch()`, reducing simulated repeated-query time from `527.2ms` (`200` calls) to `13.4ms` (`5` calls, `39.3x`); added `tests/phase6/test_embedding_lru_cache.py`.
  - `d4df843` — Added `docs/CAPACITY_AND_SCALE.md` (single-node 4 vCPU / 16 GB capacity model, saturation analysis, scale-out plan, and 9 required Postgres contract tests).
  - `aef44e2` — Added gating 60s `load-smoke` job to `.github/workflows/ci.yml` (`<=1%` error rate, `<=500ms` p95) and non-gating scheduled/dispatch `.github/workflows/load-soak.yml` (60m soak).
  - **Phase 6 Completion Pass:**
  - `182b7c5` — Added `EmbeddingService.evict(text)`; `PersistentMemoryService.erase_memory()` evicts the erased content vector and `erase_tenant()` clears the embedding cache (`test_embedding_lru_cache.py`).
  - `28b7318` — Added indexed bounded `list_scoped_memories(tenant_id, scope, status, limit)` on `SQLiteMemoryRepository`/`PersistentMemoryService`, eliminating full-table scans on `GET /v1/memories`, `/stats`, `/graph`, `api/orchestrator.py` (limit `200`), and `dreaming/orchestrator.py`. Measured at `100k` rows (`50` tenants, `135.9 MB`): **`p50=1,269.69ms / p95=2,217.57ms` → `p50=2.33ms / p95=2.53ms` (`876x` faster p95)**.
  - `feaff6c` — Upgraded `tests/load/run_benchmark.py` for embedded Qdrant + real `all-MiniLM-L6-v2` + stub `ChatProvider` (`>=99%` per-endpoint gate, `retrieval_modes`, `embedding_cache` hit rate, `--unique-queries`). Recorded `docs/load_embedded_hybrid.json`: `697` reqs, `0` errors (`100%` on all 3 endpoints), `46.36 rps`, `hybrid: 414`, cache hit rate `62.54%`, retrieve `p95=146.76ms`, ingest `p95=51.41ms`, chat `p95=488.54ms`, queue `0-1`, RSS flat `495.64 MB`.
  - `3e835bf` — Rewrote `docs/SLOS.md` strictly with measured numbers, explicitly marking unmeasured live 60m soak / 1M live stack / unique-query 10m steady & spike as `unmeasured`.
  - `af95e5f` — Added mid-run Qdrant stop/restart fault injection to `.github/workflows/load-soak.yml`.

### Remaining Phases (Not Yet Started / Pending Live Verification)
- **Phase 6 (code complete, pending live 60m soak):** Local embedded hybrid + `100k` query optimization + LRU cache + `docs/SLOS.md` + `docs/CAPACITY_AND_SCALE.md` + CI `load-smoke`/`load-soak.yml` are all committed; latest full test suite: **`350 passed, 2 skipped, 0 failed, 0 warnings`**. Live 60m Compose soak with Qdrant stop/restart & 1M live stack remain `unmeasured` (run via `workflow_dispatch` on `.github/workflows/load-soak.yml`).
- **Phase 7:** Product Correctness & Quality (LoCoMo/LongMemEval benchmark harness, CI quality gate, JEV/Dream confusion matrix, `as_of` historical queries).
- **Phase 8:** Release Engineering (GitHub Actions CI matrix `3.11`/`3.12`/`3.14`, multi-stage Docker + Compose stack with Prometheus/Grafana, `CHANGELOG.md`, deployment & rollback guide).

### Failures, Root Causes & Fixes Log
| Failure / Finding | Root Cause | Fix & Commit |
| --- | --- | --- |
| `typesafe_sdk` broke base installs | Eager top-level import in `decision/__init__.py` and `typesafe_adapter.py` | Lazy PEP 562 `__getattr__`, `None` placeholders, per-test `importorskip` (`30d23f8`, `7b9fd71`, `56d9839`) |
| `No matching distribution found for torch==2.16.0+cpu` | `--extra-index-url https://download.pytorch.org/whl/cpu` dropped from Docker install | Restored with `--require-hashes --no-deps` (`7ef169e`) |
| Missing runtime deps on clean 3.12 venv | `cryptography`, `google-genai`, `groq`, `httpx`, `numpy` not declared in `pyproject.toml` | Declared in `[project.dependencies]` + added `test_all_src_imports.py` (`95e9fb6`) |
| Docker `test` stage failed reading `monitoring/alerts.yml` | `test` stage did not `COPY monitoring/` | Added `COPY monitoring ./monitoring` in `test` stage only + hashed `requirements-dev.lock` (`a25c80f`) |
| `ModuleNotFoundError: No module named 'memory_engine'` in Docker `runtime` | Builder ran editable `pip install --no-deps -e .` pointing at `/build/src`, which `runtime` didn't copy | Normal install `pip install --no-deps .`, `package-data` for `api/static/*`, `HF_HOME=/app/.hf_cache` offline cache (`13db1bb`, `226aa64`, `45654a0`) |
| `gitleaks` flagged literal CI smoke key | Hardcoded `smoke-throwaway-key-123456` in `.github/workflows/ci.yml` | Ephemeral `openssl rand -hex 24` + `::add-mask::$SMOKE_KEY` (`29d097a`) |
| `amd64` lock-diff failed on every upstream patch | Unseeded `uv pip compile` resolved newest `hyperframe 6.2.0 -> 6.2.1` | Seeded compile from committed locks + `LOCK_DATE` `--exclude-newer` + non-gating `lock-upgrade.yml` (`4c831a2`, `e979581`, `ae3c168`) |
| `route_template()` leaked UUIDs/paths in `/metrics` on 404s | Returned raw `request.url.path` when `route` was `None` | Return `"unmatched"` on unmatched routes (`735052d`) |
| `POST /v1/experiences` lacked `index_queue_full` guard | Only other write routes checked `pending_index_sync_count()` | Added `503 index_queue_full` + `Retry-After` guard and endpoint test (`735052d`) |
| `TombstoneLog` wasn't written before erasure | `_get_tombstone_log()` read `db_path`, but `SQLiteMemoryRepository` uses `database_path`; `erasure_cli.py` only parsed JSON arrays | Fixed `database_path` lookup, wired fsync-before-erase, added `.jsonl` hash-chain replay (`0193e68`) |
| `test_backup_and_restore_drill.py` failed after real 1,005-memory drill | Asserted hardcoded `remaining_memories == 1` | Returned exact `seeded`/`concurrent_in_backup`/`erased` counts and asserted invariant (`9aa1458`) |
| `WEB_CONCURRENCY=2` exited `0` in `prod_smoke.sh` | Child workers raised `RuntimeError`, but uvicorn's multiprocessing supervisor exits `0` | Added `entrypoint.py` validating before uvicorn + `SingleProcessLock` (`flock` on `.api.lock`) + non-aborting `prod_smoke.sh` (`a8b8f50`, `665a7e7`) |
| SIGTERM subprocess tests flaked under load | Fixed `10 s` (`100 x 0.1 s`) startup wait + unclosed `PIPE` `ResourceWarning` | Shared `tests/phase6/_server_helpers.py` (`60 s` poll, port `0`, `stop_server()`) (`800a8c4`) |
| `tests/load/seed.py` schema/UUID errors | Inserted wrong `evidence_records` columns and non-UUID `ev_...` IDs | Matched v10 schema and switched to `str(uuid4())` (`834c99f`) |
| Embedded `QdrantClient` lock error in `run_benchmark.py` | `get_evidence_registry()` opened a second `QdrantClient` on same path | Reused app's single `get_memory_service()` Qdrant instance + fixed stub `ChatProvider` (`provider_name`) (`feaff6c`) |
| Erasure left vectors cached in `EmbeddingService` | `erase_memory()` / `erase_tenant()` did not touch LRU cache | Added `evict(text)` on `erase_memory()` and `clear_cache()` on `erase_tenant()` (`182b7c5`) |
| Full-table `list_memories()` scans on hot paths | `/v1/memories`, `/stats`, `/graph`, `api/orchestrator.py`, `dreaming/orchestrator.py` loaded all rows into Python | Indexed bounded `list_scoped_memories()` (`876x` faster p95 at `100k`: `2,217.57 ms -> 2.53 ms`) (`28b7318`) |
| `RESOURCE_WARNING` FD leaks in SQLite stores | Unclosed `sqlite3.Connection` objects | Wrapped `_connect()` in `@contextmanager` with `commit/rollback/close` (`c964635`) |
| Anonymous `/metrics` bypass when `MEMORY_METRICS_TOKEN` set | Auth fallthrough allowed anonymous when token matched check wasn't hit | Fixed in `authorize_metrics_request()` (`3f3a2e4`) |
| `load-smoke` failed with `ModuleNotFoundError: memory_engine` (CI run `51562944204`) | `tests/load/run_benchmark.py` eagerly imported `tests/load/seed.py` (which imports `memory_engine`) even in HTTP mode where only `httpx` is installed | Lazy-imported `seed_database` inside `if url is None:`, added `test_load_http_no_memory_engine.py`, and added fail-fast `/ready` check + container logs dump in `ci.yml` (`load-smoke`) and `load-soak.yml` (`422b29d`) |
| `backup_cli.create_online_backup` crashed on vanishing `.object-*` temp files (CI run `51573510206`) | `shutil.copytree(objects)` raced with `ObjectStore` atomic `mkstemp(prefix=".object-")` files | Replaced with `_copy_objects_safe` skipping `.object-*`/`*.tmp`, failing loudly if a referenced sharded hash vanishes (`2b67bf6`) |
| Docker smoke failed with `echo: write error: Broken pipe` (CI run `51573510206`) | `echo "$HOME_BODY" \| grep -q ...` under `set -euo pipefail` hit `SIGPIPE` when `grep -q` exited early on match | Replaced with `grep -q ... <<< "$VAR"` in `ci.yml` and `scripts/prod_smoke.sh` (`11a5fdb`) |
| `load-smoke` 99.8% error rate diagnosis & logging | Default `MEMORY_RATE_LIMIT_REQUESTS=120` per `60s` (`middleware.py:345`) returns `429` (`{"detail":"Rate limit exceeded"}`) under 4 unpaced workers; CI had no API logs on benchmark failure | Added `status_codes` + redacted `sample_error` to `run_benchmark.py`, API log dump in `ci.yml`/`load-soak.yml` (`486beec`), and raised `MEMORY_RATE_LIMIT_REQUESTS: "100000"` in `compose.ci-test.yaml` only (prod default unchanged) |
| Post-copy backup completeness verification | If a referenced object was erased *before* the copy loop reached it, the loop wouldn't see it | Added post-copy check in `_copy_objects_safe` comparing all `evidence_records.content_hash` values against backed-up objects (raising `RuntimeError` if any missing) + deterministic test (`fc8c709`) and erase-then-backup test (single memory + tenant + shared bytes across tenants, `0b91801`) |
| Soak `rss_mb` was constant `33.79` (run `51586088028`) | `_rss_mb()` called `resource.getrusage(RUSAGE_SELF).ru_maxrss`, measuring the load-generator client process in HTTP mode instead of the API container | Added `--container-name` (`docker stats --no-stream`), `rss_summary` (`first_mb`, `baseline_mb`, `last_mb`, `max_mb`, `growth_mb`, `growth_pct`), and `check_rss_growth()` failing on `>= 64 MB` AND `>= 20%` sustained growth (`bf38728`) |
| Soak `503`s masked as `error_rate: 0.0` & silent RSS fallback (run `51586088028`) | `POST /v1/chat` without an LLM key returned `503` (`9.9%` of 27,839 reqs) and was marked `ok=True`; `load-soak.yml` had no `--max-error-rate`/`--max-p95-ms`; failed `docker stats` returned `-1.0` | Fail loudly if `docker stats` fails with `--container-name`; split `outside_fault`/`inside_fault` with `status_codes_by_endpoint` and explicit `expected_chat_503` counter; enforce `error_rate <= 1%`, `p95 <= 500ms`, and `>= 99%` endpoint success in `load-soak.yml` (`a4a903f`, `08d47ab`) |
| `pytest tests/` failed collection on `test_rss_leak_check.py` (run `51622223653`) | `from tests.load.run_benchmark import ...` fails under bare `pytest tests/` because `pyproject.toml` only puts `src` on `pythonpath` | Loaded `tests/load/run_benchmark.py` via `importlib.util.spec_from_file_location` (matching `test_backup_and_restore_drill.py`); verified with `.venv/bin/pytest tests/ -rs -q` (`418f4ce`) |
| Soak RSS leak: `+204.2 MB (+45%)` | `PersistentMemoryService` kept a write-only full copy of every memory in `self.manager._memories` even in SQLite mode (`1,474 B/mem`), and `InMemoryRateLimiter` never pruned expired empty buckets; `run_benchmark.py` also aborted before writing JSON on RSS failure | Guarded all `self.manager._memories` writes/restore with `if not self._sqlite_mode:` (`1,474 -> 185 B/mem`, **`8.0x` lower**), pruned stale rate-limiter buckets (`>1024`), made `run_benchmark.py` evaluate all gates and always write `--out` JSON before raising (`f594792`); added `memories_stored` + `<=30s` sampling and `if: always()` `api-container.log` artifact upload in `load-soak.yml` (`ffb70aa`) |
| Soak retrieve `p95=2,606ms` on `0850239` | `retrieval/engine.py:375-379` called `_list_tenant_memories(tenant_id)` on every `retrieve()` just to sum `len(m.content)` for `raw_history_tokens_estimate` (deserializing all tenant rows per request) | Added indexed SQL aggregate `sum_active_content_length(tenant_id, scope)` (`120.44ms -> 11.79ms`, `10.2x` faster at 10k) + `test_raw_history_tokens_aggregate.py` (`3483a52`, `ded5823`) |
| Diagnostic on `e64e5f6`: `sqlite` jumped `59ms -> 2,751ms` under 8 workers | `PersistentMemoryService._lock` and `SQLiteMemoryRepository._lock` serialized all reads behind one Python `RLock` even in WAL mode, and every read opened/closed a new `sqlite3.Connection` with PRAGMAs | Removed `_lock` from SQLite read-only methods (`get`, `list_memories`, `list_scoped_memories`, `sum_active_content_length`) keeping `_lock` on all writes; added thread-local reusable read connection (`PRAGMA query_only=ON`). Measured `get` @ 8w: `p50 1.56ms -> 0.02ms` (`78x` faster), throughput `4,811 -> 22,714 rps` (`4.7x`). Added `test_concurrent_sqlite_reads.py` (`9b37475`) |
| 9-task ship queue (`5a158e1`–Task 9) | O(N) ranking, TypeSafe 401/403 500s, missing CI gates/docs/deploy guide | Added bounded O(1) scope-length cache (`5a158e1`, `_scope_len_lock` fix `75b940f`), TypeSafe auth fallback (`c88112f`), Task 4 invariant suite (`888dd4e`), load-only `StubChatProvider` + runbook matrix (`a1aa1ed`), CI `quality`/`trivy`/`py3.11` (`e272bdb`), docs + `openapi.json` (`c9370a9`), `docs/DEPLOYMENT.md` (`ae38950`) |
| Phase 7 queue (`0703bbc`–`PRODUCTION_READINESS.md`) | Missing JEV/retrieval evals, `as_of`, ADR 0004, DoD audit | Labelled JEV eval + rule tightening (`0703bbc`, `15/25→16/25`), `as_of` retrieval filter (`3de5851`), LoCoMo-format subset + CI gate (`62003ec`, `Recall@1/3/5=1.0, MRR=1.0`), `run_profiles.sh`, `docs/adr/0004-single-process-per-data-dir.md`, `docs/PRODUCTION_READINESS.md` DoD audit |
| Verification queue (`bdf67f0`–`4321f69`) | Live/quality verification across lint, mypy, cov, retrieve p95, `as_of`, Dream PII, live JEV, real LoCoMo | Fixed 5 real `F821` bugs (`ecd57cc`), safe `ruff --fix`+`format` (`dc45d03`, `368→177` ruff, `97` `mypy --strict`, `86.26%` coverage, `eval-gate` OK), exposed HTTP `as_of` (`bdf67f0`), redacted Dream relationship `reason` + test (`4321f69`), full `retrieve()` 10k w1 p95 `311.4→148.7ms` / w8 `3652.2→2185.0ms`, live JEV (`Gemini 13/25 52%`, `TypeSafe 14/25 56%`), real `locomo10.json` lexical (2 convs / 301 QA: `R@1=0.1429 R@3=0.2558 R@5=0.2857 MRR=0.2016`) |
| Soak `8c70fef` latency tail & diagnose | `_scope_len_cache.pop()` on every `create()` invalidates cached sum under mixed traffic (`test_ranking_o1_cache.py:52` enforces this contract); `load-diagnose.yml` lacked 15k/chat/read-only/reconcile toggle | Added `interval_series` + `--read-only` to `run_benchmark.py` (`0f6c8ef`); extended `load-diagnose.yml` to 15k/8w (read-only + mixed + chat, reconcile ON vs OFF via `compose.ci-test.yaml`); added fail-fast 15k SQLite+Qdrant count gate and `MALLOC_ARENA_MAX=2` A/B phase (`5dfb543`). |
| Soak `0f6c8ef` `sqlite_ms` linear growth | `get_evidence()` still took `repo._lock` + opened a new SQLite conn (`9b37475` missed it), `get_content()` called `get()` a 2nd time, and `retrieve()` hydrated evidence for all `all_ids` before slicing `[:limit]` (`98.5%` of `sqlite_ms`) | Switched `get_evidence()` to lock-free `_read_connection()`, added `get_content_for()`, deferred evidence hydration to top-`limit` in `RetrievalEngine.retrieve()` (`0262a28`). 12k/8w/30%-write: `sqlite_ms` p95 `124.24→28.51ms` (`4.4×`), reads `766→2495` (`3.3×`). Diversified `load-diagnose.yml` seed. Added `test_retrieve_evidence_hydration.py`. |
| Candidate count telemetry + batched `get_many()` | `search_related_memories` loops per extracted entity (`candidate_count=55/55/56` at 1k/5k/12k) and `retrieve()` called `repo.get()` once per id in `all_ids` | Added `vector_count`, `graph_count`, `candidate_count`, `loaded_candidate_count` to `stage_timings_ms`; bounded `all_ids` to `max(candidate_limit*2, 40)`; added batched `SQLiteMemoryRepository.get_many()` + `PersistentMemoryService.get_many()`. Eval gate OK (`recall@5=1.0, mrr=1.0`); added `test_retrieve_batched_shared_entities.py`. |

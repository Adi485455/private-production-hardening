# Privacy, Data Lifecycle, and PII Policy

This document describes how the Cognitive Memory Engine handles personal data, retention, portability, and audited erasure.

## 1. Audited Hard-Erasure (The Only Exception to Immutable History)

The canonical invariant is that memory history is never destroyed (`ACTIVE -> SUPERSEDED -> ARCHIVED`, where `ARCHIVED` is terminal). The **sole exception** is the explicit, audited hard-erasure path, restricted to `platform_admin` (or `admin` alias):

- `DELETE /v1/admin/memories/{memory_id}/erase?tenant_id=...`
- `DELETE /v1/admin/tenants/{tenant_id}`
- `GET /v1/admin/erasures`

When executed:
1. Canonical rows are permanently deleted from SQLite (`memories`, `domain_events`, `dream_relationships`, `index_sync_jobs`, and unreferenced `evidence_records`). For tenant erasure, `entities`, `tenant_daily_usage`, and `api_keys` are also deleted.
2. Evidence blobs under the tenant's isolated prefix (`<root>/<tenant_id>/...`) are deleted from `ObjectStore`.
3. Derived representations are deleted from `VectorIndex` (Qdrant) and `GraphIndex` / `EmbeddedGraphIndex`.
4. Pending and completed Dream jobs/results for an erased tenant are purged from `dream.sqlite3`.
5. A **minimal tombstone record** is written to `erasure_tombstones` and an entry is appended to `admin_audit_log`. Neither table stores any memory content or evidence text — only actor ID, tenant ID, target ID, timestamp, and row counts.

## 2. Retention Policies

Per-tenant retention rules are evaluated through `run_retention_pass()` and exposed via `POST /v1/admin/retention/run` (`tenant_admin` for own tenant, `platform_admin` for any tenant).

- Defaults are disabled (`0` / `0.0`):
  - `MEMORY_RETENTION_MAX_AGE_DAYS=0`
  - `MEMORY_RETENTION_MIN_IMPORTANCE=0.0`
  - `MEMORY_RETENTION_EVIDENCE_TTL_DAYS=0`
- `dry_run` defaults to `true`, returning a structured report of eligible memories and expired evidence candidates without mutating data.
- When `dry_run=false`, eligible active memories are transitioned to `ARCHIVED` via optimistic versioning (history is preserved).

## 3. Portable Data Export

Authenticated tenants can export their complete data bundle via `GET /v1/export` (optional `?include_evidence_bytes=true|false`):
- Strictly scoped to the authenticated `tenant_id`.
- Includes `memories` (all lifecycle states), `entities`, `domain_events`, `dream_relationships`, and `evidence` metadata (with optional base64-encoded raw bytes).
- Response sets `Cache-Control: no-store` and `Content-Disposition: attachment`.

## 4. PII Handling & Optional Redaction

- **Logging & metrics:** Structured logs pass through `RedactingFilter` which scrubs API keys, query-string secrets, and tracebacks. Memory content and user messages are never logged at `INFO` level and never used as metric labels.
- **Ingestion & mutation redaction hook:** Disabled by default (`MEMORY_PII_REDACTION_ENABLED=false`). When enabled, `RegexPIIRedactor` runs on **every write path**: `POST /v1/memories`, `PATCH /v1/memories/{id}`, `POST /v1/chat`, `MemoryOrchestrator.process()`, `PersistentMemoryService.create()`, and `PersistentMemoryService.update()` (covering Dream-generated writes as well). Redaction is **best-effort** regex matching — it may miss non-standard formats or occasionally redact lookalike strings. When enabled, **original unredacted text is not retained** in SQLite or `ObjectStore`. Patterns masked:
  - Email addresses -> `[REDACTED_EMAIL]`
  - US SSNs -> `[REDACTED_SSN]`
  - API tokens (`sk-...`, `gsk_...`, `pk_...`, `AKIA...`) -> `[REDACTED_TOKEN]` / `[REDACTED_AWS_KEY]`
  - Phone numbers -> `[REDACTED_PHONE]`
  - Card-like digit sequences -> `[REDACTED_CARD]`
- Callers may also inject any custom implementation of the `PIIRedactor` protocol into `MemoryOrchestrator`.
- **Backup retention & `replay-erasures`:** Hard erasure enables `PRAGMA secure_delete = ON` and runs `PRAGMA wal_checkpoint(TRUNCATE)` on the live database. Historical backups taken prior to an erasure may still contain pre-erasure rows until rotated out; operators must run `python -m memory_engine.api.erasure_cli replay-erasures --db <restored.sqlite3> --tombstones <tombstones.json>` after restoring any backup.
- **Lineage policy:** When erasing a memory that other memories supersede/derive from, the erasure response and tombstone record list those `affected_memory_ids` (IDs only, no content). Passing `cascade=true` additionally erases memories whose sole lineage source (`supersedes`) is the erased memory.
- **No compliance guarantee:** These engineering controls support privacy-aware operations but do not constitute legal advice or a formal certification (e.g., GDPR/HIPAA/SOC2 compliance depends on your deployment, key management, backup rotation, and organizational processes).

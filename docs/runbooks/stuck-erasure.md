# Runbook: Stuck Erasure

## Symptom
Alert `ErasureStuckInProgress` fires (`erasure_jobs_in_progress > 0` for >10m).

## Diagnosis
1. Inspect unfinished tombstones:
   `GET /v1/admin/erasures` (requires `platform_admin`) or query:
   `sqlite3 .memory_data/memories.sqlite3 "SELECT tombstone_id, scope_type, target_id, target_tenant_id, status, lease_owner, lease_expires_at FROM erasure_tombstones WHERE status='erasing';"`
2. Identify which derived store failed (ObjectStore, Qdrant, FalkorDB, or Dream DB).

## Remediation
1. Restore connectivity to the failing derived store.
2. Restart the API (runs `resume_pending_erasures()` on startup) or invoke `PersistentMemoryService.resume_pending_erasures()`.
3. Expired leases are automatically reclaimed after lease expiry.
4. Confirm `erasure_jobs_in_progress == 0` and run `POST /v1/indexes/reconcile`.

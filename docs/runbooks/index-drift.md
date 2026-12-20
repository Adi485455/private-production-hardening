# Runbook: Index Drift

## Symptom
Derived Qdrant or Graph results disagree with canonical SQLite memories, or orphan IDs remain after erasure.

## Diagnosis
1. Check `GET /metrics` (`index_sync_pending_jobs`, `index_sync_dead_letter_jobs`).
2. Verify Qdrant/FalkorDB connectivity and logs.

## Remediation
1. Retry pending outbox jobs: `POST /v1/indexes/retry` (requires `platform_admin`).
2. Run full reconciliation (also prunes orphans): `POST /v1/indexes/reconcile` (requires `platform_admin`).
3. Confirm `index_sync_pending_jobs` trends to `0` and retrieval matches SQLite.

# Runbook: Dead-Letter Queue

## Symptom
Alert `IndexSyncDeadLetterNonZero` fires (`index_sync_dead_letter_jobs > 0`).

## Diagnosis
1. Query dead-lettered jobs:
   `sqlite3 .memory_data/memories.sqlite3 "SELECT memory_id, requested_version, attempts, last_error FROM index_sync_jobs WHERE status='dead_letter';"`
2. Fix the underlying dependency issue (Qdrant/FalkorDB outage, invalid data, or timeout).

## Remediation
1. Run `POST /v1/indexes/reconcile` (requires `platform_admin`) to rebuild from canonical SQLite.
2. Reset verified entries if needed: `UPDATE index_sync_jobs SET status='pending', attempts=0 WHERE status='dead_letter';`
3. Confirm `index_sync_dead_letter_jobs == 0`.

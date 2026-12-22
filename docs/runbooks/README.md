# Runbook Verification Matrix

| Runbook | Automated / Scripted Verification | Notes |
| --- | --- | --- |
| [restore-from-backup.md](restore-from-backup.md) | **Verified** (`scripts/restore_drill.py` + CI `restore-drill` job + `test_tombstone_crash_and_real_drill.py`) | 1,005 memories, concurrent writer, AES-256-GCM encryption, offsite `tombstones.jsonl` replay, `dream.sqlite3` cleanup, key revocation replay |
| [provider-outage.md](provider-outage.md) | **CI Live** (`scripts/stack_smoke.sh` in `compose-smoke` job) | Stops Qdrant live, confirms degraded retrieval + `degraded_reasons`, Prometheus `retrieval_degraded_total`, `RetrievalModeDegraded` firing, restart recovery |
| [index-drift.md](index-drift.md) | **Manual** against full stack with `platform_admin` key | Requires live Qdrant/FalkorDB drift scenario + `POST /v1/indexes/retry` / `reconcile` |
| [dead-letter-queue.md](dead-letter-queue.md) | **Manual** | Unit-tested in Phase 1/4 outbox tests; operator SQL reset requires manual verification |
| [key-rotation.md](key-rotation.md) | **Manual** | Covered by unit/API tests (`POST /v1/admin/keys/{key_id}/rotate` & `revoke`); verify with live secret manager |
| [schema-migration.md](schema-migration.md) | **Manual** | `backup_cli` + migration tests pass in suite; execute during real release cutover |
| [stuck-dream-jobs.md](stuck-dream-jobs.md) | **Manual** | Lease heartbeats and reaper fencing covered by unit/multiprocess tests |
| [stuck-erasure.md](stuck-erasure.md) | **Manual** | Crash/lease-reclaim covered by `test_tombstone_crash_and_real_drill.py` and `test_phase5_leftovers.py` |

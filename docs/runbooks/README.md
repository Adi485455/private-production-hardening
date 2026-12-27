# Runbook Verification Matrix

| Runbook | Automated / Scripted Verification | Notes |
| --- | --- | --- |
| [restore-from-backup.md](restore-from-backup.md) | **Verified live** (`scripts/restore_drill.py` + CI `restore-drill` job + `test_tombstone_crash_and_real_drill.py`) | 1,005 memories, concurrent writer, AES-256-GCM encryption, offsite `tombstones.jsonl` replay, `dream.sqlite3` cleanup, key revocation replay |
| [provider-outage.md](provider-outage.md) | **Verified live (CI)** (`scripts/stack_smoke.sh` in `compose-smoke` job) | Stops Qdrant live, confirms degraded retrieval + `degraded_reasons`, Prometheus `retrieval_degraded_total`, `RetrievalModeDegraded` firing, restart recovery |
| [schema-migration.md](schema-migration.md) | **Verified local (SQL + backup_cli)** | `SELECT MAX(version) FROM schema_migrations;` → `10`; `create_online_backup` produced `dream.sqlite3` + `memories.sqlite3` |
| [dead-letter-queue.md](dead-letter-queue.md) | **Verified local (SQL)** / Manual reconcile | `SELECT COUNT(*) FROM index_sync_jobs WHERE status='dead_letter';` → `0`; `POST /v1/indexes/reconcile` requires live `platform_admin` |
| [stuck-erasure.md](stuck-erasure.md) | **Verified local (SQL)** / unit crash test | `SELECT COUNT(*) FROM erasure_tombstones WHERE status='erasing';` → `0`; lease reclaim covered by `test_phase5_leftovers.py` |
| [stuck-dream-jobs.md](stuck-dream-jobs.md) | **Verified local (SQL)** / unit lease test | `SELECT COUNT(*) FROM dream_jobs WHERE status='running';` → `0`; heartbeat/reaper covered by Phase 4 tests |
| [index-drift.md](index-drift.md) | **Manual** against live Qdrant/FalkorDB | `POST /v1/indexes/retry` / `reconcile` requires live `platform_admin` key + external indexes |
| [key-rotation.md](key-rotation.md) | **Manual** with live secret manager | Covered by API tests (`POST /v1/admin/keys/{key_id}/rotate` & `revoke`) |

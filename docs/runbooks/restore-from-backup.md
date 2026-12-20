# Runbook: Restore from Backup (incl. `replay-erasures`)

## Important WAL / `secure_delete` Notes
- Live SQLite runs with `PRAGMA secure_delete = ON` and executes `PRAGMA wal_checkpoint(TRUNCATE)` after completed erasures.
- Historical backups taken **before** an erasure may still contain erased rows until rotated out; you **must** replay tombstones after restoring.

## Procedure
1. Stop API and worker processes.
2. Restore `memories.sqlite3`, `dream.sqlite3`, and `objects/` into a fresh directory.
3. Verify SHA-256 checksums against `manifest.json`.
4. Run `PRAGMA integrity_check;` (must return `ok`).
5. Replay all erasure tombstones:
   `python -m memory_engine.api.erasure_cli replay-erasures --db <restored>/memories.sqlite3 --tombstones <tombstones.json> --objects-dir <restored>/objects`
6. Start the API and trigger `POST /v1/indexes/reconcile` so derived indexes match restored SQLite.
7. Run `python scripts/restore_drill.py` in CI/staging to validate the procedure.

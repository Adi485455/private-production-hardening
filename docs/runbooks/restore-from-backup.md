# Runbook: Restore from Backup (incl. `replay-erasures`)

## Important WAL / `secure_delete` Notes
- Live SQLite runs with `PRAGMA secure_delete = ON` and executes `PRAGMA wal_checkpoint(TRUNCATE)` after completed erasures.
- Historical backups taken **before** an erasure may still contain erased rows until rotated out; you **must** replay tombstones after restoring.

## Procedure
1. Stop API and worker processes.
2. Restore `memories.sqlite3`, `dream.sqlite3`, and `objects/` into a fresh directory.
3. Verify SHA-256 checksums against `manifest.json`.
4. Run `PRAGMA integrity_check;` (must return `ok`).
5. Replay all erasure tombstones from the **independently stored** hash-chained log (chain integrity is verified automatically):
   `python -m memory_engine.api.erasure_cli replay-erasures --db <restored>/memories.sqlite3 --tombstones <offsite>/tombstones.jsonl --objects-dir <restored>/objects`
   - To sync the live log offsite on a short interval:
     `python -m memory_engine.api.erasure_cli sync-tombstones --src .memory_data/tombstones.jsonl --dst <offsite>/tombstones.jsonl`
   - If backups are encrypted with AES-256-GCM, decrypt `memories.sqlite3.enc` and `dream.sqlite3.enc` before step 3 using `decrypt_file_aes_gcm()`.
   - Replay any post-backup API key revocations so revoked keys cannot reappear after restore.
6. Start the API and trigger `POST /v1/indexes/reconcile` so derived indexes match restored SQLite.
7. Run `python scripts/restore_drill.py` in CI/staging to validate the full 1,000+ memory encrypted restore, concurrent writer, offsite tombstone replay, key revocation, and dream DB cleanup procedure.

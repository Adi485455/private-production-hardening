# Runbook: Schema Migration

## Procedure
1. Take an online backup first:
   `python -m memory_engine.api.backup_cli --data-dir .memory_data --backup-dir backups/$(date -u +%Y%m%dT%H%M%SZ)`
2. Confirm current schema version:
   `sqlite3 .memory_data/memories.sqlite3 "SELECT MAX(version) FROM schema_migrations;"`
3. Deploy the new release; migrations execute automatically at startup and fail fast if the DB schema is newer than supported.
4. Confirm `GET /ready` returns `200`.
5. Rollback requires restoring the pre-migration backup if a destructive change was applied.

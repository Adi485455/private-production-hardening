# Single-VM Deployment Guide (Docker Compose)

Target: one Linux VM (`4 vCPU / 16 GB RAM / 50+ GB SSD`), Docker Engine + Compose plugin.

## 1. Persistent Volumes
`compose.yaml` defines three persistent named volumes (keep them on local POSIX SSD, **never** NFS/SMB because `.api.lock` uses `fcntl.flock`):
- `memory_data` → `/app/.memory_data` (`memories.sqlite3`, `dream.sqlite3`, `objects/`, `tombstones.jsonl`, `.api.lock`)
- `qdrant_data` → `/qdrant/storage`
- `falkordb_data` → `/var/lib/falkordb/data`

## 2. Required Secrets (`MEMORY_ENV=production`)
Generate strong values (store in your secret manager or root-only `.env`, mode `0600`):
```bash
MEMORY_ENV=production
MEMORY_KEY_PEPPER=$(openssl rand -hex 24)
MEMORY_API_KEYS=$(openssl rand -hex 24)
MEMORY_METRICS_TOKEN=$(openssl rand -hex 24)
GRAFANA_ADMIN_PASSWORD=$(openssl rand -hex 16)
```
Startup **fails fast** (`entrypoint.py` exits `1`) if any required secret is missing/weak, if `WEB_CONCURRENCY > 1`, or if `MEMORY_CHAT_PROVIDER=stub`.

## 3. Deploy & Start (Stop-First Ordering)
```bash
git checkout <release-tag>
docker compose build api
docker compose up -d --remove-orphans
```
> Rolling deploys **must** stop the old `api` container before starting the new one so `.api.lock` is released cleanly (`deploy.update_config.order: stop-first` is set in `compose.yaml`).

## 4. Post-Deploy Smoke Test
```bash
# 1. Readiness & liveness
curl -sf http://127.0.0.1:8000/health
curl -sf http://127.0.0.1:8000/ready
# 2. Production hardening checks
bash scripts/prod_smoke.sh cognitive-memory-engine:runtime
# 3. Full live stack outage/recovery check (in staging only!)
bash scripts/stack_smoke.sh
```

## 5. Backups & Tombstone Sync
Schedule via cron/systemd timer:
```bash
# Online SQLite + ObjectStore backup (daily)
docker exec cognitive-memory-api python -m memory_engine.api.backup_cli \
  --data-dir /app/.memory_data --backup-dir /backups/$(date -u +%Y%m%dT%H%M%SZ)

# Sync append-only erasure tombstone log offsite more frequently (every 5m)
docker exec cognitive-memory-api python -m memory_engine.api.erasure_cli sync-tombstones \
  --src /app/.memory_data/tombstones.jsonl --dst /offsite/tombstones.jsonl
```
Encrypt offsite backups with AES-256-GCM (`encrypt_file_aes_gcm`) and follow [runbooks/restore-from-backup.md](runbooks/restore-from-backup.md) for restores.

## 6. Rollback Procedure
1. Stop the bad `api` container: `docker compose stop api`
2. Check out the previous release tag: `git checkout <prev-tag>`
3. Rebuild and restart: `docker compose up -d --build api`
4. Verify `GET /ready` returns `200`.
5. If a destructive schema migration ran, restore the pre-migration backup and replay `/offsite/tombstones.jsonl`.

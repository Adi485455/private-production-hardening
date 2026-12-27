"""Versioned SQLite schema migrations and durability pragmas."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

logger = logging.getLogger(__name__)

LATEST_SCHEMA_VERSION = 10

TENANT_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")


def validate_tenant_id(tenant_id: str) -> str:
    """Restrict tenant_id to ^[A-Za-z0-9._-]{1,128}$ (excluding '.' and '..')."""
    if not TENANT_ID_RE.match(tenant_id) or tenant_id in {".", ".."}:
        raise ValueError(
            f"Invalid tenant_id {tenant_id!r}. Must match ^[A-Za-z0-9._-]{{1,128}}$."
        )
    return tenant_id


def normalize_content_hash(content: str) -> str:
    """Compute canonical normalized SHA-256 hash for active-memory deduplication."""
    normalized = " ".join(content.casefold().split())
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def configured_synchronous_mode() -> str:
    mode = os.getenv("MEMORY_SQLITE_SYNCHRONOUS", "FULL").strip().upper()
    if mode not in {"NORMAL", "FULL"}:
        raise ValueError(
            f"Invalid MEMORY_SQLITE_SYNCHRONOUS={mode!r}. Expected 'NORMAL' or 'FULL'."
        )
    return mode


def configured_busy_timeout_ms() -> int:
    raw = os.getenv("MEMORY_SQLITE_BUSY_TIMEOUT_MS", "5000").strip()
    value = int(raw)
    if value < 0:
        raise ValueError("MEMORY_SQLITE_BUSY_TIMEOUT_MS must be non-negative.")
    return value


def configured_integrity_check() -> bool:
    return os.getenv("MEMORY_SQLITE_INTEGRITY_CHECK", "true").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


def apply_sqlite_pragmas(connection: sqlite3.Connection) -> None:
    """Apply durability and concurrency pragmas to a SQLite connection."""
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA secure_delete = ON")
    connection.execute(f"PRAGMA busy_timeout = {configured_busy_timeout_ms()}")
    connection.execute(f"PRAGMA synchronous = {configured_synchronous_mode()}")


def run_migrations(
    connection: sqlite3.Connection, *, check_integrity: bool = False
) -> int:
    """Apply pending schema migrations and fail fast on newer schemas."""
    connection.execute("PRAGMA journal_mode = WAL")
    apply_sqlite_pragmas(connection)

    if check_integrity and configured_integrity_check():
        row = connection.execute("PRAGMA integrity_check").fetchone()
        status = row[0] if row else "unknown"
        if status != "ok":
            raise RuntimeError(f"SQLite integrity_check failed: {status}")

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            applied_at TEXT NOT NULL
        )
        """
    )

    row = connection.execute(
        "SELECT COALESCE(MAX(version), 0) FROM schema_migrations"
    ).fetchone()
    current_version = int(row[0]) if row else 0

    if current_version > LATEST_SCHEMA_VERSION:
        raise RuntimeError(
            f"Database schema version {current_version} is newer than "
            f"supported version {LATEST_SCHEMA_VERSION}; refusing to start."
        )

    if current_version < 1:
        _apply_v1(connection)
        _record_migration(connection, 1, "initial_canonical_schema")

    if current_version < 2:
        _apply_v2(connection)
        _record_migration(
            connection, 2, "atomic_evidence_dedup_idempotency_and_indexes"
        )

    if current_version < 3:
        _apply_v3(connection)
        _record_migration(connection, 3, "scoped_in_progress_idempotency")

    if current_version < 4:
        _apply_v4(connection)
        _record_migration(connection, 4, "multi_tenancy_api_keys_and_quotas")

    if current_version < 5:
        _apply_v5(connection)
        _record_migration(connection, 5, "admin_audit_log")

    if current_version < 6:
        _apply_v6(connection)
        _record_migration(connection, 6, "erasure_tombstones")

    if current_version < 7:
        _apply_v7(connection)
        _record_migration(connection, 7, "repair_domain_events_tenant_id")

    if current_version < 8:
        _apply_v8(connection)
        _record_migration(connection, 8, "durable_erasure_tombstone_status_and_lineage")

    if current_version < 9:
        _apply_v9(connection)
        _record_migration(connection, 9, "idempotency_keys_tenant_id_column")

    if current_version < 10:
        _apply_v10(connection)
        _record_migration(connection, 10, "worker_leases_for_sync_and_erasure")

    return LATEST_SCHEMA_VERSION


def _record_migration(connection: sqlite3.Connection, version: int, name: str) -> None:
    connection.execute(
        "INSERT INTO schema_migrations(version, name, applied_at) VALUES (?, ?, ?)",
        (version, name, datetime.now(UTC).isoformat()),
    )
    connection.commit()


def _apply_v1(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS memories (
            memory_id TEXT PRIMARY KEY,
            version INTEGER NOT NULL,
            record_json TEXT NOT NULL
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS domain_events (
            event_id TEXT PRIMARY KEY,
            memory_id TEXT NOT NULL,
            memory_version INTEGER NOT NULL,
            occurred_at TEXT NOT NULL,
            record_json TEXT NOT NULL
        )
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_events_memory
        ON domain_events(memory_id, occurred_at)
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS dream_relationships (
            relationship_id TEXT PRIMARY KEY,
            source_memory_id TEXT NOT NULL,
            target_memory_id TEXT NOT NULL,
            relation_type TEXT NOT NULL,
            confidence REAL NOT NULL,
            status TEXT NOT NULL,
            reason TEXT NOT NULL,
            evidence_ids_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY(source_memory_id) REFERENCES memories(memory_id),
            FOREIGN KEY(target_memory_id) REFERENCES memories(memory_id)
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS index_sync_jobs (
            memory_id TEXT PRIMARY KEY,
            requested_version INTEGER NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            updated_at TEXT NOT NULL
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS entities (
            entity_id TEXT PRIMARY KEY,
            scope TEXT NOT NULL,
            name TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            record_json TEXT NOT NULL
        )
        """
    )
    connection.commit()


def _column_names(connection: sqlite3.Connection, table: str) -> set[str]:
    rows = connection.execute(f"PRAGMA table_info({table})").fetchall()
    return {row[1] for row in rows}


def _apply_v2(connection: sqlite3.Connection) -> None:
    # 1. Add indexed columns to memories & backfill from existing record_json
    mem_cols = _column_names(connection, "memories")
    if "scope" not in mem_cols:
        connection.execute(
            "ALTER TABLE memories ADD COLUMN scope TEXT NOT NULL DEFAULT 'user'"
        )
    if "status" not in mem_cols:
        connection.execute(
            "ALTER TABLE memories ADD COLUMN status TEXT NOT NULL DEFAULT 'active'"
        )
    if "normalized_hash" not in mem_cols:
        connection.execute("ALTER TABLE memories ADD COLUMN normalized_hash TEXT")

    rows = connection.execute("SELECT memory_id, record_json FROM memories").fetchall()
    active_groups: dict[tuple[str, str], list[tuple[str, str, dict[str, Any]]]] = {}
    for row in rows:
        mid = row[0]
        data = json.loads(row[1])
        scope = data.get("scope", "user")
        status = data.get("status", "active")
        norm_hash = normalize_content_hash(data.get("content", ""))
        connection.execute(
            "UPDATE memories SET scope = ?, status = ?, normalized_hash = ? WHERE memory_id = ?",
            (scope, status, norm_hash, mid),
        )
        if status == "active":
            active_groups.setdefault((scope, norm_hash), []).append(
                (str(data.get("created_at", "")), mid, data)
            )

    # Deterministically keep the newest active memory per (scope, normalized_hash)
    # and archive older duplicates while recording an audit event.
    now_iso = datetime.now(UTC).isoformat()
    for (scope, norm_hash), group in active_groups.items():
        if len(group) <= 1:
            continue
        group.sort(key=lambda item: (item[0], item[1]), reverse=True)
        for _, dup_mid, data in group[1:]:
            new_ver = int(data.get("version", 1)) + 1
            data["status"] = "archived"
            data["version"] = new_ver
            data["updated_at"] = now_iso
            connection.execute(
                "UPDATE memories SET version = ?, status = 'archived', record_json = ? WHERE memory_id = ?",
                (
                    new_ver,
                    json.dumps(data, ensure_ascii=False, sort_keys=True),
                    dup_mid,
                ),
            )
            ev_id = str(uuid4())
            ev_json = json.dumps(
                {
                    "event_id": ev_id,
                    "event_type": "memory.archived",
                    "memory_id": dup_mid,
                    "memory_version": new_ver,
                    "occurred_at": now_iso,
                    "operation_id": "migration_v2_dedup",
                    "metadata": {
                        "reason": "duplicate_active_memory_archived_by_migration"
                    },
                },
                ensure_ascii=False,
                sort_keys=True,
            )
            connection.execute(
                "INSERT INTO domain_events(event_id, memory_id, memory_version, occurred_at, record_json) VALUES (?, ?, ?, ?, ?)",
                (ev_id, dup_mid, new_ver, now_iso, ev_json),
            )
            logger.warning(
                "Migration v2 archived duplicate active memory: memory_id=%s scope=%s hash=%s",
                dup_mid,
                scope,
                norm_hash,
            )

    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_memories_scope_status ON memories(scope, status)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_memories_id_version ON memories(memory_id, version)"
    )
    connection.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_memories_active_dedup
        ON memories(scope, normalized_hash)
        WHERE status = 'active' AND normalized_hash IS NOT NULL
        """
    )

    # 2. Evidence metadata table (for atomic memory + evidence persistence)
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS evidence_records (
            evidence_id TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            content_hash TEXT NOT NULL,
            observed_at TEXT NOT NULL,
            source_uri TEXT,
            source_span TEXT,
            metadata_json TEXT NOT NULL
        )
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_evidence_content_hash ON evidence_records(content_hash)"
    )

    # 3. Idempotency keys table
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS idempotency_keys (
            idempotency_key TEXT NOT NULL,
            method TEXT NOT NULL,
            path TEXT NOT NULL,
            request_hash TEXT NOT NULL,
            status_code INTEGER NOT NULL,
            response_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            PRIMARY KEY (idempotency_key, method, path)
        )
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_idempotency_expires ON idempotency_keys(expires_at)"
    )

    # 4. Dead-letter status on index_sync_jobs
    sync_cols = _column_names(connection, "index_sync_jobs")
    if "status" not in sync_cols:
        connection.execute(
            "ALTER TABLE index_sync_jobs ADD COLUMN status TEXT NOT NULL DEFAULT 'pending'"
        )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_index_sync_status ON index_sync_jobs(status, updated_at)"
    )
    connection.commit()


def _apply_v3(connection: sqlite3.Connection) -> None:
    """Rebuild idempotency_keys with principal_id scoping and in_progress state."""
    connection.execute("DROP TABLE IF EXISTS idempotency_keys")
    connection.execute(
        """
        CREATE TABLE idempotency_keys (
            principal_id TEXT NOT NULL,
            idempotency_key TEXT NOT NULL,
            method TEXT NOT NULL,
            path TEXT NOT NULL,
            request_hash TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'in_progress',
            status_code INTEGER NOT NULL DEFAULT 0,
            response_json TEXT NOT NULL DEFAULT '',
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            PRIMARY KEY (principal_id, method, path, idempotency_key)
        )
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_idempotency_expires ON idempotency_keys(expires_at)"
    )
    connection.commit()


def _apply_v4(connection: sqlite3.Connection) -> None:
    """Add tenant_id columns/indexes, api_keys table, and tenant_daily_usage table."""
    for table in ("memories", "entities", "domain_events", "dream_relationships"):
        cols = _column_names(connection, table)
        if "tenant_id" not in cols:
            connection.execute(
                f"ALTER TABLE {table} ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default'"
            )

    connection.execute("DROP INDEX IF EXISTS idx_memories_active_dedup")
    connection.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_memories_active_dedup
        ON memories(tenant_id, scope, normalized_hash)
        WHERE status = 'active' AND normalized_hash IS NOT NULL
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_memories_tenant_scope_status ON memories(tenant_id, scope, status)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_entities_tenant_scope ON entities(tenant_id, scope)"
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_events_tenant_memory ON domain_events(tenant_id, memory_id, occurred_at)"
    )

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS api_keys (
            key_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            name TEXT NOT NULL,
            salt TEXT NOT NULL,
            key_hash TEXT NOT NULL,
            scopes_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            revoked_at TEXT
        )
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_api_keys_tenant ON api_keys(tenant_id, revoked_at)"
    )

    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS tenant_daily_usage (
            tenant_id TEXT NOT NULL,
            usage_date TEXT NOT NULL,
            request_count INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (tenant_id, usage_date)
        )
        """
    )
    connection.commit()


def _apply_v5(connection: sqlite3.Connection) -> None:
    """Add append-only admin_audit_log table."""
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS admin_audit_log (
            audit_id TEXT PRIMARY KEY,
            actor_key_id TEXT NOT NULL,
            actor_tenant_id TEXT NOT NULL,
            actor_role TEXT NOT NULL,
            action TEXT NOT NULL,
            target_tenant_id TEXT,
            target_resource_id TEXT,
            occurred_at TEXT NOT NULL,
            details_json TEXT NOT NULL
        )
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_admin_audit_time ON admin_audit_log(occurred_at)"
    )
    connection.commit()


def _apply_v6(connection: sqlite3.Connection) -> None:
    """Add minimal non-content erasure_tombstones table for audited hard erasure."""
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS erasure_tombstones (
            tombstone_id TEXT PRIMARY KEY,
            scope_type TEXT NOT NULL,
            target_id TEXT NOT NULL,
            target_tenant_id TEXT NOT NULL,
            actor_key_id TEXT NOT NULL,
            actor_tenant_id TEXT NOT NULL,
            erased_at TEXT NOT NULL,
            counts_json TEXT NOT NULL
        )
        """
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_erasure_tombstones_tenant ON erasure_tombstones(target_tenant_id, erased_at)"
    )
    connection.commit()


def _apply_v7(connection: sqlite3.Connection) -> None:
    """Backfill/repair domain_events.tenant_id from canonical memories by memory_id."""
    connection.execute(
        """
        UPDATE domain_events
        SET tenant_id = (
            SELECT m.tenant_id FROM memories m WHERE m.memory_id = domain_events.memory_id
        )
        WHERE EXISTS (
            SELECT 1 FROM memories m
            WHERE m.memory_id = domain_events.memory_id
              AND m.tenant_id != domain_events.tenant_id
        )
        """
    )
    connection.commit()


def _apply_v8(connection: sqlite3.Connection) -> None:
    """Add durable status, reason, and affected_ids_json columns to erasure_tombstones."""
    cols = _column_names(connection, "erasure_tombstones")
    if "status" not in cols:
        connection.execute(
            "ALTER TABLE erasure_tombstones ADD COLUMN status TEXT NOT NULL DEFAULT 'completed'"
        )
    if "reason" not in cols:
        connection.execute(
            "ALTER TABLE erasure_tombstones ADD COLUMN reason TEXT NOT NULL DEFAULT 'user_request'"
        )
    if "affected_ids_json" not in cols:
        connection.execute(
            "ALTER TABLE erasure_tombstones ADD COLUMN affected_ids_json TEXT NOT NULL DEFAULT '[]'"
        )
    if "pending_hashes_json" not in cols:
        connection.execute(
            "ALTER TABLE erasure_tombstones ADD COLUMN pending_hashes_json TEXT NOT NULL DEFAULT '[]'"
        )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_erasure_tombstones_status ON erasure_tombstones(status)"
    )
    connection.commit()


def _extract_tenant_from_principal(principal_id: str) -> str:
    """Best-effort tenant_id extraction from legacy idempotency principal_id values."""
    if not principal_id.startswith("tenant:"):
        return "default"
    rest = principal_id[len("tenant:") :]
    if rest.endswith(":anonymous"):
        return rest[: -len(":anonymous")] or "default"
    if ":key:" in rest:
        return rest.rsplit(":key:", 1)[0] or "default"
    return rest or "default"


def _apply_v9(connection: sqlite3.Connection) -> None:
    """Add tenant_id column to idempotency_keys and backfill from principal_id."""
    cols = _column_names(connection, "idempotency_keys")
    if "tenant_id" not in cols:
        connection.execute(
            "ALTER TABLE idempotency_keys ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default'"
        )
    rows = connection.execute(
        "SELECT rowid, principal_id FROM idempotency_keys"
    ).fetchall()
    for row in rows:
        extracted = _extract_tenant_from_principal(str(row[1]))
        connection.execute(
            "UPDATE idempotency_keys SET tenant_id = ? WHERE rowid = ?",
            (extracted, row[0]),
        )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_idempotency_tenant ON idempotency_keys(tenant_id)"
    )
    connection.commit()


def _apply_v10(connection: sqlite3.Connection) -> None:
    """Add lease_owner and lease_expires_at columns for multi-worker claim safety."""
    for table in ("index_sync_jobs", "erasure_tombstones"):
        cols = _column_names(connection, table)
        if "lease_owner" not in cols:
            connection.execute(f"ALTER TABLE {table} ADD COLUMN lease_owner TEXT")
        if "lease_expires_at" not in cols:
            connection.execute(f"ALTER TABLE {table} ADD COLUMN lease_expires_at TEXT")
    connection.commit()

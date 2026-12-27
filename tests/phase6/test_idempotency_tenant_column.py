"""Tests for idempotency_keys.tenant_id column, v9 backfill, and exact-equality erasure."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_migration_v9_backfills_tenant_id_and_erasure_uses_exact_equality(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    svc = PersistentMemoryService(repo)

    # Seed memories for "acme", "acme:eu" (legacy), "a_b", and "aXb"
    for tid in ("acme", "acme:eu", "a_b", "aXb"):
        svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=f"fact for {tid}",
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(EvidenceId.new(),),
                scope="user",
                tenant_id=tid,
            )
        )

    # Simulate legacy v8 idempotency_keys rows before tenant_id column existed
    conn = sqlite3.connect(db_path)
    conn.execute("DELETE FROM schema_migrations WHERE version >= 9")
    conn.execute("DROP TABLE idempotency_keys")
    conn.execute(
        """
        CREATE TABLE idempotency_keys (
            principal_id TEXT NOT NULL,
            idempotency_key TEXT NOT NULL,
            method TEXT NOT NULL,
            path TEXT NOT NULL,
            request_hash TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'completed',
            status_code INTEGER NOT NULL DEFAULT 200,
            response_json TEXT NOT NULL DEFAULT '{}',
            created_at TEXT NOT NULL,
            expires_at TEXT NOT NULL,
            PRIMARY KEY (principal_id, method, path, idempotency_key)
        )
        """
    )
    for principal, k in (
        ("tenant:acme:key:1111", "k1"),
        ("tenant:acme:eu:key:2222", "k2"),
        ("tenant:a_b:anonymous", "k3"),
        ("tenant:aXb:anonymous", "k4"),
    ):
        conn.execute(
            "INSERT INTO idempotency_keys VALUES (?, ?, 'POST', '/v1/memories', 'h', 'completed', 200, '{}', '2026-01-01', '2099-01-01')",
            (principal, k),
        )
    conn.commit()
    conn.close()

    # Re-open triggers migration v9 backfill
    repo2 = SQLiteMemoryRepository(db_path)
    svc2 = PersistentMemoryService(repo2)

    conn = sqlite3.connect(db_path)
    backfilled = dict(
        conn.execute(
            "SELECT idempotency_key, tenant_id FROM idempotency_keys"
        ).fetchall()
    )
    conn.close()
    assert backfilled == {"k1": "acme", "k2": "acme:eu", "k3": "a_b", "k4": "aXb"}

    # Erase "acme" -> "acme:eu" must remain untouched!
    svc2.erase_tenant("acme", actor_key_id="plat", actor_tenant_id="ops")
    conn = sqlite3.connect(db_path)
    remaining_keys = {
        r[0] for r in conn.execute("SELECT tenant_id FROM idempotency_keys").fetchall()
    }
    conn.close()
    assert "acme" not in remaining_keys
    assert "acme:eu" in remaining_keys
    assert len(repo2.list_memories(tenant_id="acme:eu")) == 1

    # Erase "a_b" -> "aXb" must remain untouched! (proves no SQL LIKE '_' wildcard)
    svc2.erase_tenant("a_b", actor_key_id="plat", actor_tenant_id="ops")
    conn = sqlite3.connect(db_path)
    remaining_keys2 = {
        r[0] for r in conn.execute("SELECT tenant_id FROM idempotency_keys").fetchall()
    }
    conn.close()
    assert remaining_keys2 == {"acme:eu", "aXb"}
    assert len(repo2.list_memories(tenant_id="aXb")) == 1

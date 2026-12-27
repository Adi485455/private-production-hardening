"""Tests for migration v7 repairing domain_events.tenant_id and full lifecycle erasure."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_migration_v7_repairs_mismatched_domain_events_tenant_id(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    svc = PersistentMemoryService(repo)

    m1 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Tenant A initial fact",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="tenant_a",
        )
    )
    # Simulate legacy bug: domain_events row written with wrong tenant_id='default'
    conn = sqlite3.connect(db_path)
    conn.execute(
        "UPDATE domain_events SET tenant_id = 'default' WHERE memory_id = ?",
        (str(m1.memory_id),),
    )
    conn.execute("DELETE FROM schema_migrations WHERE version >= 7")
    conn.commit()
    conn.close()

    # Re-opening runs migration v7 and repairs the row
    repo2 = SQLiteMemoryRepository(db_path)
    conn = sqlite3.connect(db_path)
    row = conn.execute(
        "SELECT tenant_id FROM domain_events WHERE memory_id = ?", (str(m1.memory_id),)
    ).fetchone()
    conn.close()
    assert row is not None and row[0] == "tenant_a"
    assert repo2.get(m1.memory_id, tenant_id="tenant_a").tenant_id == "tenant_a"


def test_create_update_supersede_transition_erase_leaves_zero_domain_events(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    svc = PersistentMemoryService(repo)

    m1 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="First version for tenant_x",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="tenant_x",
        )
    )
    svc.update(m1.memory_id, expected_version=1, content="Updated version for tenant_x")

    m2 = Memory(
        memory_id=MemoryId.new(),
        content="Replacement version for tenant_x",
        memory_type=MemoryType.SEMANTIC,
        evidence_ids=(EvidenceId.new(),),
        scope="user",
        tenant_id="tenant_x",
        supersedes=(m1.memory_id,),
    )
    svc.create_superseding(m2, m1.memory_id, expected_version=2)
    svc.archive(m2.memory_id, expected_version=1)

    conn = sqlite3.connect(db_path)
    before = conn.execute(
        "SELECT COUNT(*) FROM domain_events WHERE tenant_id = 'tenant_x'"
    ).fetchone()[0]
    mismatched = conn.execute(
        "SELECT COUNT(*) FROM domain_events WHERE memory_id IN (?, ?) AND tenant_id != 'tenant_x'",
        (str(m1.memory_id), str(m2.memory_id)),
    ).fetchone()[0]
    conn.close()
    assert (
        before == 5
    )  # create, update, create_superseding(m2), supersede(m1), archive(m2)
    assert mismatched == 0

    repo.erase_tenant("tenant_x", actor_key_id="plat", actor_tenant_id="ops")

    conn = sqlite3.connect(db_path)
    remaining = conn.execute(
        "SELECT COUNT(*) FROM domain_events WHERE tenant_id = 'tenant_x'"
    ).fetchone()[0]
    remaining_by_id = conn.execute(
        "SELECT COUNT(*) FROM domain_events WHERE memory_id IN (?, ?)",
        (str(m1.memory_id), str(m2.memory_id)),
    ).fetchone()[0]
    conn.close()
    assert remaining == 0
    assert remaining_by_id == 0

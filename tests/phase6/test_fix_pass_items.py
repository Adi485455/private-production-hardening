"""Tests covering Items 4, 5, and 6 of the pre-Phase-4 fix pass."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.migrations import normalize_content_hash
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_completed_tombstone_clears_pending_hashes_and_contains_only_metadata(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    obj = ObjectStore(tmp_path / "objects")
    ev_reg = EvidenceRegistry(tmp_path / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)

    secret = "TOMBSTONE_SECRET_999"
    ev = ev_reg.prepare(secret.encode("utf-8"), source="chat", tenant_id="t1")
    mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content=secret,
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )

    res = svc.erase_memory(mem.memory_id, tenant_id="t1", object_store=obj)
    assert res["status"] == "completed"

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    row = conn.execute(
        "SELECT * FROM erasure_tombstones WHERE tombstone_id = ?",
        (res["tombstone_id"],),
    ).fetchone()
    conn.close()

    assert row is not None
    assert row["status"] == "completed"
    assert row["pending_hashes_json"] == "[]"
    assert secret not in repr(dict(row))
    assert ev.content_hash not in repr(dict(row))
    assert row["target_id"] == str(mem.memory_id)
    assert row["target_tenant_id"] == "t1"
    assert row["reason"] == "user_request"


def test_pii_redaction_on_create_superseding_and_consistent_normalized_hash(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_PII_REDACTION_ENABLED", "true")
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    svc = PersistentMemoryService(repo)

    m1 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="User email is first@example.com",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="t1",
        )
    )
    m2 = Memory(
        memory_id=MemoryId.new(),
        content="Updated email is second@example.com",
        memory_type=MemoryType.SEMANTIC,
        evidence_ids=(EvidenceId.new(),),
        scope="user",
        tenant_id="t1",
        supersedes=(m1.memory_id,),
    )
    saved_m2 = svc.create_superseding(m2, m1.memory_id, expected_version=1)
    assert "second@example.com" not in saved_m2.content
    assert "[REDACTED_EMAIL]" in saved_m2.content

    conn = sqlite3.connect(db_path)
    stored_hash = conn.execute(
        "SELECT normalized_hash FROM memories WHERE memory_id = ?",
        (str(saved_m2.memory_id),),
    ).fetchone()[0]
    conn.close()
    assert stored_hash == normalize_content_hash("Updated email is [REDACTED_EMAIL]")


def test_erase_lineage_reports_dream_relationship_linked_memories(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    svc = PersistentMemoryService(repo)

    m1 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Source fact for dream link",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="t1",
        )
    )
    m2 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Reflective insight linked via Dream",
            memory_type=MemoryType.REFLECTIVE,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="t1",
        )
    )
    svc.record_dream_relationship(
        str(m1.memory_id),
        str(m2.memory_id),
        relation_type="supports",
        confidence=0.9,
        reason="reflective synthesis",
    )

    res = svc.erase_memory(m1.memory_id, tenant_id="t1")
    assert str(m2.memory_id) in res["affected_memory_ids"]
    # Non-cascade erasure preserves m2
    assert repo.get(m2.memory_id, tenant_id="t1").memory_id == m2.memory_id

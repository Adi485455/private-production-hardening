"""Task 4 invariant verification: entity tenant IDs, no LIKE in erase_tenant,
pending_hashes_json cleared on erasure completion, and PII redaction on superseding writes.
"""

from __future__ import annotations

import inspect
from pathlib import Path

from memory_engine.formation.extractor import EntityExtractor
from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_entity_ids_include_tenant_id() -> None:
    ext = EntityExtractor()
    e1 = ext.extract("Alice works on Qdrant.", scope="user", tenant_id="tenant_a")
    e2 = ext.extract("Alice works on Qdrant.", scope="user", tenant_id="tenant_b")
    assert e1 and e2
    assert {str(e.entity_id) for e in e1}.isdisjoint({str(e.entity_id) for e in e2})


def test_erase_tenant_uses_equality_never_like() -> None:
    src = inspect.getsource(SQLiteMemoryRepository.erase_tenant)
    assert "LIKE" not in src.upper()


def test_pending_hashes_json_cleared_on_erasure_completion(tmp_path: Path) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    obj = ObjectStore(tmp_path / "obj")
    ev_reg = EvidenceRegistry(tmp_path / "ev", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    ev = ev_reg.prepare(b"erase me", source="test", tenant_id="t1")
    mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="erase me",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )
    res = svc.erase_memory(mem.memory_id, tenant_id="t1", object_store=obj)
    assert res["status"] == "completed"
    import sqlite3

    with sqlite3.connect(tmp_path / "m.sqlite3") as conn:
        row = conn.execute(
            "SELECT status, pending_hashes_json FROM erasure_tombstones WHERE tombstone_id = ?",
            (res["tombstone_id"],),
        ).fetchone()
    assert row == ("completed", "[]")


def test_pii_redaction_covers_create_superseding(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("MEMORY_PII_REDACTION_ENABLED", "true")
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)

    ev1 = ev_reg.prepare(b"contact a@example.com", source="test", tenant_id="t1")
    m1 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="contact a@example.com",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev1.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev1,
    )
    assert "a@example.com" not in m1.content

    ev2 = ev_reg.prepare(
        b"contact b@example.com instead", source="test", tenant_id="t1"
    )
    m2 = svc.create_superseding(
        Memory(
            memory_id=MemoryId.new(),
            content="contact b@example.com instead",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev2.evidence_id,),
            scope="user",
            tenant_id="t1",
            supersedes=(m1.memory_id,),
        ),
        superseded_memory_id=m1.memory_id,
        expected_version=1,
        evidence=ev2,
    )
    assert "b@example.com" not in m2.content

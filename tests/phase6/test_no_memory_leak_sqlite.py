"""Regression tests proving SQLite mode does not retain memories in manager._memories."""

from __future__ import annotations

from pathlib import Path

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_sqlite_mode_never_populates_in_memory_manager_dict(tmp_path: Path) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)

    for i in range(50):
        txt = f"memory-{i}"
        ev = ev_reg.prepare(txt.encode(), source="test", tenant_id="t1")
        m = svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=txt,
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev.evidence_id,),
                scope="user",
                tenant_id="t1",
            ),
            evidence=ev,
        )
        if i == 0:
            svc.update(m.memory_id, expected_version=1, content="memory-0-updated")

    assert len(svc.manager._memories) == 0

    # Reopening against existing SQLite data must also keep manager._memories empty
    svc2 = PersistentMemoryService(repo)
    assert len(svc2.manager._memories) == 0
    assert len(svc2.list_memories(tenant_id="t1")) == 50

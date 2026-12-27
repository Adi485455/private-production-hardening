"""Tests for indexed, bounded list_scoped_memories replacing full-table scans."""

from __future__ import annotations

from pathlib import Path

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryStatus, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_list_scoped_memories_filters_tenant_scope_status_and_limit(
    tmp_path: Path,
) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)

    for tenant in ("t1", "t2"):
        for scope in ("user", "project"):
            for i in range(5):
                txt = f"{tenant}-{scope}-{i}"
                ev = ev_reg.prepare(txt.encode(), source="test", tenant_id=tenant)
                mem = svc.create(
                    Memory(
                        memory_id=MemoryId.new(),
                        content=txt,
                        memory_type=MemoryType.SEMANTIC,
                        evidence_ids=(ev.evidence_id,),
                        scope=scope,
                        tenant_id=tenant,
                    ),
                    evidence=ev,
                )
                if i == 0 and tenant == "t1" and scope == "user":
                    svc.archive(mem.memory_id, expected_version=1)

    res = svc.list_scoped_memories(
        tenant_id="t1", scope="user", status=MemoryStatus.ACTIVE.value, limit=3
    )
    assert len(res) == 3
    assert all(
        m.tenant_id == "t1" and m.scope == "user" and m.status == MemoryStatus.ACTIVE
        for m in res
    )

    all_t1_user = svc.list_scoped_memories(tenant_id="t1", scope="user")
    assert len(all_t1_user) == 5

"""Tests verifying IndexSynchronizer.reconcile() skips already-synced memories."""

from __future__ import annotations

from pathlib import Path

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.index_sync import IndexSynchronizer
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _TrackingIndex:
    def __init__(self) -> None:
        self.ids: set[str] = set()
        self.upsert_calls: list[str] = []
        self.delete_calls: list[str] = []

    def upsert(self, memory: Memory) -> None:
        mid = str(memory.memory_id)
        self.ids.add(mid)
        self.upsert_calls.append(mid)

    def upsert_memory(self, memory: Memory) -> None:
        self.upsert(memory)

    def delete(self, memory_id: str) -> None:
        self.ids.discard(memory_id)
        self.delete_calls.append(memory_id)

    def delete_memory(self, memory_id: str, *, tenant_id: str | None = None) -> None:
        self.delete(memory_id)

    def list_memory_ids(self) -> set[str]:
        return set(self.ids)

    def expand_from_memories(self, memory_ids, *, scope: str, limit: int):
        return []

    def upsert_memory_relationship(self, *args, **kwargs) -> None:
        return None


def test_reconcile_skips_already_synced_repairs_missing_and_prunes_orphans(tmp_path: Path) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    vec = _TrackingIndex()
    graph = _TrackingIndex()
    sync = IndexSynchronizer(canonical_source=svc, vector_index=vec, graph_index=graph)

    ev = ev_reg.prepare(b"hello", source="test", tenant_id="t1")
    mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="hello",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )
    vec.ids.add("orphan-vec")
    graph.ids.add("orphan-graph")

    # 1. First reconcile indexes the missing memory and prunes both orphans
    r1 = sync.reconcile()
    assert r1.total == 1 and r1.successful == 1
    assert vec.upsert_calls == [str(mem.memory_id)]
    assert graph.upsert_calls == [str(mem.memory_id)]
    assert "orphan-vec" in vec.delete_calls
    assert "orphan-graph" in graph.delete_calls

    # 2. Second reconcile performs ZERO redundant upserts
    vec.upsert_calls.clear()
    graph.upsert_calls.clear()
    r2 = sync.reconcile()
    assert r2.total == 0
    assert vec.upsert_calls == []
    assert graph.upsert_calls == []

    # 3. Missing from one derived index triggers repair
    vec.ids.discard(str(mem.memory_id))
    r3 = sync.reconcile()
    assert r3.total == 1
    assert vec.upsert_calls == [str(mem.memory_id)]

    # 4. Explicit force_reindex=True rebuilds even when already synced
    vec.upsert_calls.clear()
    r4 = sync.reconcile(force_reindex=True)
    assert r4.total == 1
    assert vec.upsert_calls == [str(mem.memory_id)]

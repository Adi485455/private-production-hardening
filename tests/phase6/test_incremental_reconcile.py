"""Tests verifying IndexSynchronizer.reconcile() repairs stale signatures and skips unchanged ones."""

from __future__ import annotations

import hashlib
from pathlib import Path

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryStatus, MemoryType
from memory_engine.retrieval.engine import RetrievalEngine
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.index_sync import IndexSynchronizer
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def _sig(memory: Memory) -> tuple[int, str, str]:
    return (
        int(memory.version),
        memory.status.value,
        hashlib.sha256(memory.content.encode("utf-8")).hexdigest(),
    )


class _TrackingIndex:
    def __init__(self) -> None:
        self.sigs: dict[str, tuple[int, str, str]] = {}
        self.upsert_calls: list[str] = []
        self.delete_calls: list[str] = []
        self.stale_search_ids: list[str] = []

    def upsert(self, memory: Memory) -> None:
        mid = str(memory.memory_id)
        self.sigs[mid] = _sig(memory)
        self.upsert_calls.append(mid)

    def upsert_memory(self, memory: Memory) -> None:
        self.upsert(memory)

    def delete(self, memory_id: str) -> None:
        self.sigs.pop(memory_id, None)
        self.delete_calls.append(memory_id)

    def delete_memory(self, memory_id: str, *, tenant_id: str | None = None) -> None:
        self.delete(memory_id)

    def list_memory_ids(self) -> set[str]:
        return set(self.sigs.keys())

    def list_memory_signatures(self) -> dict[str, tuple[int, str, str]]:
        return dict(self.sigs)

    def search(
        self,
        query: str,
        *,
        scope: str,
        limit: int,
        score_threshold=None,
        tenant_id: str = "default",
    ):
        return [{"memory_id": mid, "score": 0.99} for mid in self.stale_search_ids]

    def expand_from_memories(self, memory_ids, *, scope: str, limit: int):
        return []

    def upsert_memory_relationship(self, *args, **kwargs) -> None:
        return None


def test_reconcile_skips_unchanged_repairs_stale_and_prunes_orphans(
    tmp_path: Path,
) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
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
    mid = str(mem.memory_id)
    vec.sigs["orphan-vec"] = (1, "active", "deadbeef")
    graph.sigs["orphan-graph"] = (1, "active", "deadbeef")

    # 1. First reconcile indexes the missing memory and prunes both orphans
    r1 = sync.reconcile()
    assert r1.total == 1 and r1.successful == 1
    assert vec.upsert_calls == [mid]
    assert graph.upsert_calls == [mid]
    assert "orphan-vec" in vec.delete_calls
    assert "orphan-graph" in graph.delete_calls

    # 2. Second reconcile performs ZERO redundant upserts
    vec.upsert_calls.clear()
    graph.upsert_calls.clear()
    assert sync.reconcile().total == 0
    assert vec.upsert_calls == []
    assert graph.upsert_calls == []

    # 3. Stale CONTENT/REDACTION with same ID and version MUST be repaired (fails on 8c8d53e)
    vec.sigs[mid] = (
        mem.version,
        mem.status.value,
        hashlib.sha256(b"UNREDACTED_OLD").hexdigest(),
    )
    r_content = sync.reconcile()
    assert r_content.total == 1
    assert vec.upsert_calls == [mid]
    assert vec.sigs[mid] == _sig(mem)

    # 4. Stale STATUS with same ID and version MUST be repaired (fails on 8c8d53e)
    vec.upsert_calls.clear()
    graph.upsert_calls.clear()
    graph.sigs[mid] = (mem.version, MemoryStatus.ARCHIVED.value, _sig(mem)[2])
    r_status = sync.reconcile()
    assert r_status.total == 1
    assert graph.upsert_calls == [mid]
    assert graph.sigs[mid] == _sig(mem)

    # 5. Stale VERSION after update MUST be repaired (fails on 8c8d53e)
    updated = svc.update(mem.memory_id, expected_version=1, content="updated text")
    vec.upsert_calls.clear()
    graph.upsert_calls.clear()
    r_ver = sync.reconcile()
    assert r_ver.total == 1
    assert vec.upsert_calls == [mid]
    assert graph.upsert_calls == [mid]
    assert vec.sigs[mid] == _sig(updated)

    # 6. Explicit force_reindex=True rebuilds even when already synced
    vec.upsert_calls.clear()
    assert sync.reconcile(force_reindex=True).total == 1
    assert vec.upsert_calls == [mid]


def test_retrieve_never_returns_superseded_archived_or_erased_when_index_is_stale(
    tmp_path: Path,
) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)
    vec = _TrackingIndex()
    graph = _TrackingIndex()

    def _mk(text: str) -> Memory:
        ev = ev_reg.prepare(text.encode(), source="test", tenant_id="t1")
        return svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=text,
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev.evidence_id,),
                scope="user",
                tenant_id="t1",
            ),
            evidence=ev,
        )

    m_sup = _mk("superseded fact")
    m_arc = _mk("archived fact")
    m_ers = _mk("erased fact")
    m_ok = _mk("active fact")

    svc.supersede(m_sup.memory_id, expected_version=1)
    svc.archive(m_arc.memory_id, expected_version=1)
    svc.erase_memory(m_ers.memory_id, tenant_id="t1")

    # Simulate stale vector index returning ALL 4 IDs including superseded/archived/erased
    vec.stale_search_ids = [
        str(m_sup.memory_id),
        str(m_arc.memory_id),
        str(m_ers.memory_id),
        str(m_ok.memory_id),
    ]
    engine = RetrievalEngine(
        memory_service=svc,
        evidence_registry=ev_reg,
        vector_index=vec,
        graph_index=graph,
    )
    res = engine.retrieve("fact", scope="user", limit=10, tenant_id="t1")
    returned_ids = {str(item.memory.memory_id) for item in res.items}
    assert returned_ids == {str(m_ok.memory_id)}

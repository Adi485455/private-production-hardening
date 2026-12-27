"""Tests for durable resumable erasure, reconcile pruning, lineage reporting, and cascade."""

from __future__ import annotations

from pathlib import Path

from qdrant_client import QdrantClient

from memory_engine.dreaming.models import DreamJob
from memory_engine.dreaming.queue import DreamQueue
from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.index_sync import IndexSynchronizer
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository
from memory_engine.storage.vector_index import VectorIndex


class _FailingOnceVectorIndex(VectorIndex):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.fail_deletes = False

    def delete(self, memory_id: str) -> None:
        if self.fail_deletes:
            raise RuntimeError("Simulated Qdrant outage during erasure")
        super().delete(memory_id)


def test_durable_erasure_resumes_after_crash_and_reconcile_prunes_orphans(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    obj = ObjectStore(tmp_path / "objects")
    ev_reg = EvidenceRegistry(tmp_path / "evidence", obj, sqlite_repository=repo)
    vec = _FailingOnceVectorIndex(
        client=QdrantClient(":memory:"), collection_name="test_durable"
    )
    graph = EmbeddedGraphIndex()
    sync = IndexSynchronizer(repo, graph, vec, job_repository=repo)
    svc = PersistentMemoryService(repo, index_synchronizer=sync)
    dream_queue = DreamQueue(tmp_path / "dream.sqlite3")

    ev = ev_reg.prepare(b"sensitive content", source="chat", tenant_id="t1")
    mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="sensitive content",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )
    dream_queue.enqueue(DreamJob(tenant_id="t1", trigger_event_ids=("ev-1",)))

    # Simulate Qdrant outage mid-erasure (crash after SQLite delete)
    vec.fail_deletes = True
    res = svc.erase_memory(mem.memory_id, tenant_id="t1", object_store=obj)
    assert res["status"] == "erasing"
    assert len(repo.list_unfinished_erasures()) == 1
    assert str(mem.memory_id) in vec.list_memory_ids()

    # Pending sync/process_pending must NOT resurrect erased memory
    sync.process_pending()
    assert str(mem.memory_id) not in {str(m.memory_id) for m in repo.list_memories()}

    # Recover: restart calls resume_pending_erasures()
    vec.fail_deletes = False
    completed = svc.resume_pending_erasures(object_store=obj, dream_queue=dream_queue)
    assert completed == 1
    assert repo.list_unfinished_erasures() == ()
    assert str(mem.memory_id) not in vec.list_memory_ids()
    assert str(mem.memory_id) not in graph.list_memory_ids()

    # Simulate orphan left in Qdrant and graph, verify reconcile() prunes both
    orphan_mem = Memory(
        memory_id=MemoryId.new(),
        content="orphan ghost",
        memory_type=MemoryType.SEMANTIC,
        evidence_ids=(EvidenceId.new(),),
        scope="user",
        tenant_id="t1",
    )
    vec.upsert(orphan_mem)
    graph.upsert_memory(orphan_mem)
    assert str(orphan_mem.memory_id) in vec.list_memory_ids()
    assert str(orphan_mem.memory_id) in graph.list_memory_ids()

    sync.reconcile()
    assert str(orphan_mem.memory_id) not in vec.list_memory_ids()
    assert str(orphan_mem.memory_id) not in graph.list_memory_ids()


def test_erasure_reports_lineage_and_supports_cascade(tmp_path: Path) -> None:
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    svc = PersistentMemoryService(repo)

    m1 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Original fact",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="t1",
        )
    )
    m2 = Memory(
        memory_id=MemoryId.new(),
        content="Derived solely from m1",
        memory_type=MemoryType.SEMANTIC,
        evidence_ids=(EvidenceId.new(),),
        scope="user",
        tenant_id="t1",
        supersedes=(m1.memory_id,),
    )
    svc.create_superseding(m2, m1.memory_id, expected_version=1)

    res = svc.erase_memory(m1.memory_id, tenant_id="t1", cascade=True)
    assert str(m2.memory_id) in res["affected_memory_ids"]
    assert str(m2.memory_id) in res["sole_derived_memory_ids"]
    assert str(m2.memory_id) in res["cascaded_memory_ids"]
    assert repo.list_memories(tenant_id="t1") == ()

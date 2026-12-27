"""Critical review tests for candidate cap, batched get_many, evidence hydration, reconcile signatures, and lock-free reads."""

from __future__ import annotations

import concurrent.futures
from pathlib import Path

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryStatus, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.index_sync import IndexSynchronizer
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _FakeVector:
    def __init__(self) -> None:
        self.items: dict[str, tuple[int, str, str]] = {}

    def upsert(self, memory: Memory) -> None:
        import hashlib

        self.items[str(memory.memory_id)] = (
            int(memory.version),
            memory.status.value,
            hashlib.sha256(memory.content.encode("utf-8")).hexdigest(),
        )

    def delete(self, memory_id: str) -> None:
        self.items.pop(memory_id, None)

    def list_memory_ids(self) -> set[str]:
        return set(self.items.keys())

    def list_memory_signatures(self) -> dict[str, tuple[int, str, str]]:
        return dict(self.items)


def test_get_many_and_evidence_content_for_enforce_tenant_isolation(
    tmp_path: Path,
) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    obj = ObjectStore(tmp_path / "obj")
    ev_reg = EvidenceRegistry(tmp_path / "ev", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)

    e1 = ev_reg.prepare(b"tenant1-secret", source="test", tenant_id="t1")
    e2 = ev_reg.prepare(b"tenant2-secret", source="test", tenant_id="t2")
    m1 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="t1 note",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(e1.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=e1,
    )
    m2 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="t2 note",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(e2.evidence_id,),
            scope="user",
            tenant_id="t2",
        ),
        evidence=e2,
    )

    loaded = svc.get_many([str(m1.memory_id), str(m2.memory_id)], tenant_id="t1")
    assert set(loaded.keys()) == {str(m1.memory_id)}

    ev1 = ev_reg.get(e1.evidence_id)
    assert ev_reg.get_content_for(ev1, tenant_id="t1") == b"tenant1-secret"


def test_reconcile_detects_stale_content_and_status_signatures(tmp_path: Path) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    obj = ObjectStore(tmp_path / "obj")
    ev_reg = EvidenceRegistry(tmp_path / "ev", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    vec = _FakeVector()
    graph = EmbeddedGraphIndex()
    sync = IndexSynchronizer(
        canonical_source=svc, graph_index=graph, vector_index=vec, job_repository=repo
    )

    e = ev_reg.prepare(b"orig", source="test", tenant_id="t1")
    m = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="original text",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(e.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=e,
    )
    sync.reconcile()
    assert str(m.memory_id) in vec.items

    # Tamper vector signature to simulate missed content/status update.
    vec.items[str(m.memory_id)] = (m.version, "active", "0" * 64)
    sync.reconcile()
    assert vec.items[str(m.memory_id)][2] != "0" * 64

    # Archive memory and verify reconcile removes it from vector index and marks graph node archived.
    svc.archive(m.memory_id, expected_version=m.version)
    sync.reconcile()
    assert str(m.memory_id) not in vec.items
    assert graph._memories[str(m.memory_id)]["status"] == "archived"


def test_lock_free_get_many_and_get_evidence_under_concurrent_writes(
    tmp_path: Path,
) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    obj = ObjectStore(tmp_path / "obj")
    ev_reg = EvidenceRegistry(tmp_path / "ev", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)

    seed_mids: list[str] = []
    seed_eids = []
    for i in range(40):
        ev = ev_reg.prepare(f"seed-{i}".encode(), source="test", tenant_id="t1")
        m = svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=f"seed memory {i}",
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev.evidence_id,),
                scope="user",
                tenant_id="t1",
            ),
            evidence=ev,
        )
        seed_mids.append(str(m.memory_id))
        seed_eids.append(ev.evidence_id)

    def _writer(wid: int) -> int:
        for j in range(15):
            ev = ev_reg.prepare(f"w-{wid}-{j}".encode(), source="test", tenant_id="t1")
            svc.create(
                Memory(
                    memory_id=MemoryId.new(),
                    content=f"writer {wid} note {j}",
                    memory_type=MemoryType.SEMANTIC,
                    evidence_ids=(ev.evidence_id,),
                    scope="user",
                    tenant_id="t1",
                ),
                evidence=ev,
            )
        return 15

    def _reader(_: int) -> int:
        for _ in range(30):
            batch = svc.get_many(seed_mids, tenant_id="t1")
            assert len(batch) == 40
            for eid in seed_eids[:5]:
                assert ev_reg.get(eid).source == "test"
        return 30

    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        futs = [pool.submit(_writer, i) for i in range(4)] + [
            pool.submit(_reader, i) for i in range(8)
        ]
        assert sum(f.result() for f in futs) == 300

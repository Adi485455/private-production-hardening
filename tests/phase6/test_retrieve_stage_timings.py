"""Tests verifying per-stage retrieval timing telemetry is emitted accurately."""

from __future__ import annotations

from pathlib import Path

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.retrieval.engine import RetrievalEngine
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _FakeVec:
    def __init__(self, mem_id: str) -> None:
        self._mid = mem_id

    def search(
        self,
        query: str,
        *,
        scope: str,
        limit: int,
        score_threshold=None,
        tenant_id: str = "default",
    ):
        return [{"memory_id": self._mid, "score": 0.9}]


def test_retrieve_emits_all_stage_timings(tmp_path: Path) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)
    ev = ev_reg.prepare(b"stage timing memory", source="test", tenant_id="t1")
    mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="stage timing memory",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )
    graph = EmbeddedGraphIndex()
    graph.upsert_memory(mem)
    eng = RetrievalEngine(
        memory_service=svc,
        evidence_registry=ev_reg,
        vector_index=_FakeVec(str(mem.memory_id)),
        graph_index=graph,
    )
    out = eng.retrieve("stage timing", scope="user", limit=5, tenant_id="t1")
    assert set(out.stage_timings_ms.keys()) >= {
        "vector_ms",
        "embed_lock_wait_ms",
        "embed_encode_ms",
        "graph_ms",
        "lexical_ms",
        "sqlite_ms",
        "ranking_ms",
        "total_ms",
    }
    assert all(v >= 0.0 for v in out.stage_timings_ms.values())

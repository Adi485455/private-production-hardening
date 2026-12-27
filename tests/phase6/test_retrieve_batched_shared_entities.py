"""Tests for bounded candidate loading, batched get_many(), and shared-entity ranking."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

from memory_engine.formation.extractor import EntityExtractor
from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.retrieval.engine import RetrievalEngine
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _FakeVectorIndex:
    def __init__(self, hits: list[dict[str, object]]) -> None:
        self._hits = hits

    def search(self, query: str, *, scope: str, tenant_id: str, limit: int, score_threshold=None):
        return self._hits[:limit]


def test_retrieve_bounds_and_batches_shared_entity_candidates(tmp_path: Path) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    obj = ObjectStore(tmp_path / "obj")
    ev_reg = EvidenceRegistry(tmp_path / "ev", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    graph = EmbeddedGraphIndex()
    ext = EntityExtractor()

    shared_text = "team deploys Qdrant Postgres FalkorDB Rust FastAPI Python"
    entities = ext.extract(shared_text, scope="user", tenant_id="t1")
    vec_hits = []
    target_id = None

    for i in range(60):
        txt = f"{shared_text} service-{i}"
        ev = ev_reg.prepare(txt.encode("utf-8"), source="test", tenant_id="t1")
        mem = svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=txt,
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev.evidence_id,),
                scope="user",
                tenant_id="t1",
                importance=0.95 if i == 0 else 0.5,
                entity_ids=tuple(e.entity_id for e in entities),
            ),
            evidence=ev,
        )
        graph.upsert_memory(mem)
        if i == 0:
            for e in entities:
                graph.upsert_entity(e)
        if i == 10:
            target_id = str(mem.memory_id)
        if i < 25:
            vec_hits.append({"memory_id": str(mem.memory_id), "score": 0.99 - i * 0.01})

    # Give target_id (just outside expand_from_memories' top-10 seed_set) a direct
    # RELATED_TO link from vec_hits[0] so it deterministically receives graph_rank=1.
    assert target_id is not None
    graph.upsert_memory_relationship(
        vec_hits[0]["memory_id"],
        target_id,
        relation_type="supports",
        confidence=0.95,
    )

    # Seed an extra memory in another tenant sharing the exact same entity names.
    other_ev = ev_reg.prepare(b"other tenant Qdrant secret", source="test", tenant_id="t2")
    other_ent = ext.extract("Qdrant", scope="user", tenant_id="t2")
    other_mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="other tenant Qdrant secret",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(other_ev.evidence_id,),
            scope="user",
            tenant_id="t2",
            entity_ids=tuple(e.entity_id for e in other_ent),
        ),
        evidence=other_ev,
    )
    graph.upsert_memory(other_mem)
    for e in other_ent:
        graph.upsert_entity(e)

    engine = RetrievalEngine(
        memory_service=svc,
        evidence_registry=ev_reg,
        vector_index=_FakeVectorIndex(vec_hits),
        graph_index=graph,
    )

    with (
        patch.object(repo, "get_many", wraps=repo.get_many) as spy_many,
        patch.object(repo, "get", wraps=repo.get) as spy_get,
    ):
        out = engine.retrieve("Qdrant Postgres FalkorDB Rust FastAPI Python", scope="user", tenant_id="t1", limit=5)

    assert len(out.items) == 5
    # target_id receives direct graph_rank=1 plus vector_rank=11, deterministically placing it in top 5.
    assert target_id in {str(item.memory.memory_id) for item in out.items}
    assert all(item.memory.tenant_id == "t1" for item in out.items)
    assert out.stage_timings_ms["candidate_count"] >= out.stage_timings_ms["loaded_candidate_count"]
    assert out.stage_timings_ms["loaded_candidate_count"] <= 40.0
    assert out.stage_timings_ms["vector_count"] == 20.0
    assert out.stage_timings_ms["graph_count"] >= 1.0
    # Exactly one batched SQLite query, zero per-candidate get() calls.
    assert spy_many.call_count == 1
    assert spy_get.call_count == 0

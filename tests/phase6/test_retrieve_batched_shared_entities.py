"""Tests for bounded candidate loading, batched get_many(), and deterministic graph ranking."""

from __future__ import annotations

import json
import os
import subprocess
import sys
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

    def search(
        self,
        query: str,
        *,
        scope: str,
        tenant_id: str,
        limit: int,
        score_threshold=None,
    ):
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
            target_id = str(mem.memory_id)
        if i < 25:
            vec_hits.append({"memory_id": str(mem.memory_id), "score": 0.99 - i * 0.01})

    # Seed an extra memory in another tenant sharing the exact same entity names.
    other_ev = ev_reg.prepare(
        b"other tenant Qdrant secret", source="test", tenant_id="t2"
    )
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
        out = engine.retrieve(
            "Qdrant Postgres FalkorDB Rust FastAPI Python",
            scope="user",
            tenant_id="t1",
            limit=5,
        )

    assert len(out.items) == 5
    # With equal graph evidence receiving equal graph rank, target_id (vector_rank=1, importance=0.95)
    # deterministically ranks first regardless of PYTHONHASHSEED.
    assert str(out.items[0].memory.memory_id) == target_id
    assert all(item.memory.tenant_id == "t1" for item in out.items)
    assert (
        out.stage_timings_ms["candidate_count"]
        >= out.stage_timings_ms["loaded_candidate_count"]
    )
    assert out.stage_timings_ms["loaded_candidate_count"] <= 40.0
    assert out.stage_timings_ms["vector_count"] == 20.0
    assert out.stage_timings_ms["graph_count"] >= 1.0
    assert spy_many.call_count == 1
    assert spy_get.call_count == 0


def test_graph_ranking_identical_across_pythonhashseeds() -> None:
    script = """
import json, tempfile
from pathlib import Path
from memory_engine.formation.extractor import EntityExtractor
from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.retrieval.engine import RetrievalEngine
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository

class FakeVec:
    def __init__(self, hits): self._hits = hits
    def search(self, query, *, scope, tenant_id, limit, score_threshold=None):
        return self._hits[:limit]

with tempfile.TemporaryDirectory() as td:
    root = Path(td)
    repo = SQLiteMemoryRepository(root / "m.sqlite3")
    ev_reg = EvidenceRegistry(root / "ev", ObjectStore(root / "obj"), sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    graph = EmbeddedGraphIndex()
    ext = EntityExtractor()
    shared = "team deploys Qdrant Postgres FalkorDB Rust FastAPI Python"
    ents = ext.extract(shared, scope="user", tenant_id="t1")
    for e in ents:
        graph.upsert_entity(e)
    hits = []
    for i in range(60):
        txt = f"{shared} service-{i}"
        ev = ev_reg.prepare(txt.encode("utf-8"), source="test", tenant_id="t1")
        mid = f"00000000-0000-0000-0000-{i:012d}"
        m = Memory(
            memory_id=MemoryId(value=mid),
            content=txt,
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
            importance=0.95 if i == 0 else 0.5,
            entity_ids=tuple(e.entity_id for e in ents),
        )
        svc.create(m, evidence=ev)
        graph.upsert_memory(m)
        if i < 25:
            hits.append({"memory_id": mid, "score": 0.99 - i * 0.01})
    eng = RetrievalEngine(memory_service=svc, evidence_registry=ev_reg, vector_index=FakeVec(hits), graph_index=graph)
    out = eng.retrieve(shared, scope="user", tenant_id="t1", limit=5)
    print(json.dumps([str(it.memory.memory_id) for it in out.items]))
"""
    results = []
    for seed in ("1", "2", "3", "4", "5"):
        env = dict(os.environ, PYTHONHASHSEED=seed)
        proc = subprocess.run(
            [sys.executable, "-c", script],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        results.append(json.loads(proc.stdout.strip()))
    assert all(r == results[0] for r in results), (
        f"Non-deterministic results across hash seeds: {results}"
    )
    assert results[0][0] == "00000000-0000-0000-0000-000000000000"

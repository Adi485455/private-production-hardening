"""Regression tests for lock-free get_evidence() and top-limit evidence hydration."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import patch

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.retrieval.engine import RetrievalEngine
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _FakeVectorIndex:
    def __init__(self, hits: list[dict[str, object]]) -> None:
        self._hits = hits

    def search(self, query: str, *, scope: str, tenant_id: str, limit: int):
        return self._hits[:limit]


def test_retrieve_hydrates_evidence_only_for_top_limit_once(tmp_path: Path) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    obj = ObjectStore(tmp_path / "obj")
    ev_reg = EvidenceRegistry(tmp_path / "ev", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)

    hits = []
    for i in range(6):
        txt = f"candidate note {i}"
        ev = ev_reg.prepare(txt.encode("utf-8"), source="test", tenant_id="t1")
        mem = svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=txt,
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev.evidence_id,),
                scope="user",
                tenant_id="t1",
                importance=0.9 - i * 0.05,
            ),
            evidence=ev,
        )
        hits.append({"memory_id": str(mem.memory_id), "score": 0.9 - i * 0.05})

    engine = RetrievalEngine(
        memory_service=svc,
        evidence_registry=ev_reg,
        vector_index=_FakeVectorIndex(hits),
    )

    with (
        patch.object(ev_reg, "get", wraps=ev_reg.get) as spy_get,
        patch.object(
            ev_reg, "get_content_for", wraps=ev_reg.get_content_for
        ) as spy_content_for,
    ):
        out = engine.retrieve("candidate note", scope="user", tenant_id="t1", limit=2)

    assert len(out.items) == 2
    assert all(item.evidence_complete and len(item.evidence) == 1 for item in out.items)
    # Only the top 2 results are hydrated, and each evidence_id is queried ONCE (not twice).
    assert spy_get.call_count == 2
    assert spy_content_for.call_count == 2

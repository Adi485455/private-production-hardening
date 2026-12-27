"""Tests for tenant-scoped SQL aggregate replacing _list_tenant_memories() in retrieve()."""

from __future__ import annotations

from pathlib import Path

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryStatus, MemoryType
from memory_engine.retrieval.engine import RetrievalEngine
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _StaticVec:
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
        return [{"memory_id": self._mid, "score": 0.95}]


def test_sum_active_content_length_matches_python_and_isolates_tenants(
    tmp_path: Path,
) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)

    def _add(tenant: str, scope: str, content: str) -> Memory:
        ev = ev_reg.prepare(content.encode("utf-8"), source="test", tenant_id=tenant)
        return svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=content,
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev.evidence_id,),
                scope=scope,
                tenant_id=tenant,
            ),
            evidence=ev,
        )

    _add("tA", "user", "hello world")  # 11 chars (active)
    _add("tA", "user", "café ☕")  # 6 chars unicode (active)
    m_sup = _add("tA", "user", "superseded!")  # excluded after supersede
    m_arc = _add("tA", "user", "archived!!")  # excluded after archive
    _add("tA", "project", "other scope text")  # excluded (different scope)
    _add(
        "tB", "user", "other tenant secret text should never count"
    )  # excluded (different tenant)

    svc.supersede(m_sup.memory_id, expected_version=1)
    svc.archive(m_arc.memory_id, expected_version=1)

    expected_tA_user = sum(
        len(m.content)
        for m in svc.list_memories(tenant_id="tA")
        if m.scope == "user" and m.status == MemoryStatus.ACTIVE
    )
    assert expected_tA_user == len("hello world") + len("café ☕")
    assert (
        repo.sum_active_content_length(tenant_id="tA", scope="user") == expected_tA_user
    )
    assert (
        svc.sum_active_content_length(tenant_id="tA", scope="user") == expected_tA_user
    )
    assert svc.sum_active_content_length(tenant_id="tB", scope="user") == len(
        "other tenant secret text should never count"
    )
    assert svc.sum_active_content_length(tenant_id="tA", scope="missing") == 0


def test_retrieve_does_not_call_list_memories_on_hybrid_path(
    tmp_path: Path, monkeypatch
) -> None:
    from memory_engine.retrieval.engine import reset_retrieval_breakers

    reset_retrieval_breakers()
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)
    ev = ev_reg.prepare(b"hybrid item text", source="test", tenant_id="t1")
    mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="hybrid item text",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )
    graph = EmbeddedGraphIndex()
    graph.upsert_memory(mem)

    def _boom(*args, **kwargs):
        raise AssertionError(
            "retrieve() must NOT call list_memories() on the hybrid path!"
        )

    monkeypatch.setattr(svc, "list_memories", _boom)
    monkeypatch.setattr(repo, "list_memories", _boom)

    eng = RetrievalEngine(
        memory_service=svc,
        evidence_registry=ev_reg,
        vector_index=_StaticVec(str(mem.memory_id)),
        graph_index=graph,
    )
    out = eng.retrieve("hybrid", scope="user", limit=5, tenant_id="t1")
    assert len(out.items) == 1
    assert out.raw_history_tokens_estimate == max(1, len("hybrid item text") // 4)

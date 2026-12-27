"""Tests for historical as_of retrieval, tenant isolation, and erasure safety."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.retrieval.engine import RetrievalEngine, reset_retrieval_breakers
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _StaticVec:
    def __init__(self, ids: list[str]) -> None:
        self._ids = ids

    def search(
        self,
        query: str,
        *,
        scope: str,
        limit: int,
        score_threshold=None,
        tenant_id: str = "default",
    ):
        return [{"memory_id": mid, "score": 0.9} for mid in self._ids]


def test_as_of_filters_future_memories_isolates_tenants_and_respects_erasure(
    tmp_path: Path,
) -> None:
    reset_retrieval_breakers()
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)
    t0 = datetime(2026, 1, 1, tzinfo=UTC)
    t1 = t0 + timedelta(days=1)
    t2 = t0 + timedelta(days=2)

    def _add(tenant: str, text: str, created_at: datetime) -> Memory:
        ev = ev_reg.prepare(text.encode(), source="test", tenant_id=tenant)
        return svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=text,
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev.evidence_id,),
                scope="user",
                tenant_id=tenant,
                created_at=created_at,
                updated_at=created_at,
                learned_at=created_at,
            ),
            evidence=ev,
        )

    m_old = _add("t1", "old fact", t0)
    m_erased = _add("t1", "erased fact", t0)
    m_new = _add("t1", "new fact", t2)
    m_other = _add("t2", "other tenant fact", t0)

    # Erase m_erased AFTER t1; querying as_of=t1 must still NEVER return it
    svc.erase_memory(m_erased.memory_id, tenant_id="t1")

    vec = _StaticVec(
        [
            str(m_old.memory_id),
            str(m_erased.memory_id),
            str(m_new.memory_id),
            str(m_other.memory_id),
        ]
    )
    eng = RetrievalEngine(
        memory_service=svc,
        evidence_registry=ev_reg,
        vector_index=vec,
        graph_index=EmbeddedGraphIndex(),
    )

    res_t1 = eng.retrieve("fact", scope="user", tenant_id="t1", limit=10, as_of=t1)
    ids_t1 = {str(item.memory.memory_id) for item in res_t1.items}
    assert ids_t1 == {str(m_old.memory_id)}

    # Without as_of, both active t1 memories appear (still no erased or t2)
    res_now = eng.retrieve("fact", scope="user", tenant_id="t1", limit=10)
    assert {str(item.memory.memory_id) for item in res_now.items} == {
        str(m_old.memory_id),
        str(m_new.memory_id),
    }


def test_http_retrieve_as_of_isolates_tenants(tmp_path: Path, monkeypatch) -> None:
    from fastapi.testclient import TestClient

    from memory_engine.api.app import app
    from memory_engine.api.dependencies import (
        get_evidence_registry,
        get_index_synchronizer,
        get_memory_service,
        get_vector_index,
    )
    from memory_engine.api.keys import ApiKeyStore

    reset_retrieval_breakers()
    monkeypatch.setenv("MEMORY_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "test-pepper-at-least-16-chars")
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)
    ks = ApiKeyStore(db_path)
    _, key_a = ks.create_key(tenant_id="tenant_a", name="a", scopes=("read", "write"))
    _, key_b = ks.create_key(tenant_id="tenant_b", name="b", scopes=("read", "write"))

    t0 = datetime(2026, 2, 1, tzinfo=UTC)
    t1 = t0 + timedelta(days=1)
    t2 = t0 + timedelta(days=2)

    def _add(tenant: str, text: str, ts: datetime) -> Memory:
        ev = ev_reg.prepare(text.encode(), source="test", tenant_id=tenant)
        return svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=text,
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev.evidence_id,),
                scope="user",
                tenant_id=tenant,
                created_at=ts,
                updated_at=ts,
                learned_at=ts,
            ),
            evidence=ev,
        )

    m_a_old = _add("tenant_a", "alpha old", t0)
    _add("tenant_a", "alpha new", t2)
    _add("tenant_b", "alpha secret tenant_b", t0)

    class _Sync:
        graph_index = EmbeddedGraphIndex()

    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev_reg
    app.dependency_overrides[get_vector_index] = lambda: _StaticVec(
        [str(m_a_old.memory_id)]
    )
    app.dependency_overrides[get_index_synchronizer] = lambda: _Sync()
    try:
        client = TestClient(app)
        r = client.post(
            "/v1/memories/retrieve",
            headers={"X-API-Key": key_a},
            json={
                "query": "alpha",
                "scope": "user",
                "limit": 5,
                "as_of": t1.isoformat(),
            },
        )
        assert r.status_code == 200, r.text
        ids = [it["memory"]["memory_id"] for it in r.json()["items"]]
        assert ids == [str(m_a_old.memory_id)]

        r_b = client.post(
            "/v1/memories/retrieve",
            headers={"X-API-Key": key_b},
            json={
                "query": "alpha",
                "scope": "user",
                "limit": 5,
                "as_of": t1.isoformat(),
            },
        )
        assert r_b.status_code == 200, r_b.text
        assert str(m_a_old.memory_id) not in [
            it["memory"]["memory_id"] for it in r_b.json()["items"]
        ]
    finally:
        app.dependency_overrides.clear()

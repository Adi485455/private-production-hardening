"""Tests for Phase 3 audited hard-erasure path (memory and tenant)."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import (
    get_dream_orchestrator,
    get_evidence_registry,
    get_memory_service,
)
from memory_engine.api.keys import ApiKeyStore
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.dreaming.models import DreamJob
from memory_engine.dreaming.queue import DreamQueue
from memory_engine.kernel.ids import EntityId, MemoryId
from memory_engine.kernel.models import Entity, Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _FakeVectorIndex:
    def __init__(self) -> None:
        self.points: dict[str, str] = {}  # memory_id -> tenant_id

    def sync_memory(self, memory: Memory) -> None:
        self.points[str(memory.memory_id)] = memory.tenant_id

    def upsert(self, memory: Memory) -> None:
        self.points[str(memory.memory_id)] = memory.tenant_id

    def delete(self, memory_id: str) -> None:
        self.points.pop(memory_id, None)

    def delete_tenant(self, tenant_id: str) -> None:
        self.points = {mid: t for mid, t in self.points.items() if t != tenant_id}


class _FakeSync:
    def __init__(self, vec: _FakeVectorIndex, graph: EmbeddedGraphIndex) -> None:
        self.vector_index = vec
        self.graph_index = graph

    def sync_memory(self, memory: Memory) -> None:
        self.vector_index.upsert(memory)
        self.graph_index.upsert_memory(memory)


class _FakeDreamOrchestrator:
    def __init__(self, queue: DreamQueue) -> None:
        self.queue = queue


def _setup(tmp_path: Path):
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    obj_store = ObjectStore(tmp_path / "objects")
    ev_reg = EvidenceRegistry(tmp_path / "evidence", obj_store, sqlite_repository=repo)
    vec = _FakeVectorIndex()
    graph = EmbeddedGraphIndex()
    sync = _FakeSync(vec, graph)
    svc = PersistentMemoryService(repo, index_synchronizer=sync)
    dream_queue = DreamQueue(tmp_path / "dream.sqlite3")
    dream_orch = _FakeDreamOrchestrator(dream_queue)
    return db_path, repo, obj_store, ev_reg, vec, graph, svc, dream_queue, dream_orch


def test_erase_single_memory_removes_from_all_stores_and_preserves_other_tenant(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "test-pepper-at-least-16-chars")
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    get_rate_limiter().reset()

    db_path, repo, obj_store, ev_reg, vec, graph, svc, _, dream_orch = _setup(tmp_path)
    key_store = ApiKeyStore(db_path)
    _, plat_key = key_store.create_key(
        tenant_id="ops", name="plat", scopes=["platform_admin", "read", "write"]
    )
    _, ta_admin_key = key_store.create_key(
        tenant_id="tenant_a", name="ta-admin", scopes=["tenant_admin", "read", "write"]
    )

    secret_a = "SUPER_SECRET_USER_A_DATA_987654"
    secret_b = "TENANT_B_SAFE_DATA_123456"

    ev_a = ev_reg.prepare(secret_a.encode("utf-8"), source="test", tenant_id="tenant_a")
    mem_a = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content=secret_a,
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev_a.evidence_id,),
            scope="user",
            tenant_id="tenant_a",
        ),
        evidence=ev_a,
    )
    ev_b = ev_reg.prepare(secret_b.encode("utf-8"), source="test", tenant_id="tenant_b")
    mem_b = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content=secret_b,
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev_b.evidence_id,),
            scope="user",
            tenant_id="tenant_b",
        ),
        evidence=ev_b,
    )

    assert obj_store.exists(ev_a.content_hash, tenant_id="tenant_a")
    assert str(mem_a.memory_id) in vec.points
    assert str(mem_a.memory_id) in graph._memories

    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev_reg
    app.dependency_overrides[get_dream_orchestrator] = lambda: dream_orch
    try:
        client = TestClient(app)

        # tenant_admin must be rejected with 403
        r_denied = client.delete(
            f"/v1/admin/memories/{mem_a.memory_id}/erase?tenant_id=tenant_a",
            headers={"X-API-Key": ta_admin_key},
        )
        assert r_denied.status_code == 403

        # platform_admin erases mem_a
        r_ok = client.delete(
            f"/v1/admin/memories/{mem_a.memory_id}/erase?tenant_id=tenant_a",
            headers={"X-API-Key": plat_key},
        )
        assert r_ok.status_code == 200
        body = r_ok.json()
        assert body["erased"] is True
        assert body["counts"]["memories"] == 1
        assert body["counts"]["evidence_objects"] == 1

        # Unknown memory returns 404
        r_404 = client.delete(
            f"/v1/admin/memories/{mem_a.memory_id}/erase?tenant_id=tenant_a",
            headers={"X-API-Key": plat_key},
        )
        assert r_404.status_code == 404

        # Tombstone listing works and contains NO secret content
        r_ts = client.get(
            "/v1/admin/erasures?tenant_id=tenant_a", headers={"X-API-Key": plat_key}
        )
        assert r_ts.status_code == 200
        assert r_ts.json()["count"] == 1
        assert secret_a not in r_ts.text
    finally:
        app.dependency_overrides.clear()

    # Verify unrecoverable from SQLite tables, ObjectStore, VectorIndex, Graph
    conn = sqlite3.connect(db_path)
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM memories WHERE memory_id = ?", (str(mem_a.memory_id),)
        ).fetchone()[0]
        == 0
    )
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM domain_events WHERE memory_id = ?",
            (str(mem_a.memory_id),),
        ).fetchone()[0]
        == 0
    )
    assert (
        conn.execute(
            "SELECT COUNT(*) FROM evidence_records WHERE evidence_id = ?",
            (str(ev_a.evidence_id),),
        ).fetchone()[0]
        == 0
    )
    conn.close()

    assert not obj_store.exists(ev_a.content_hash, tenant_id="tenant_a")
    assert str(mem_a.memory_id) not in vec.points
    assert str(mem_a.memory_id) not in graph._memories

    # Verify tenant_b untouched
    assert repo.get(mem_b.memory_id, tenant_id="tenant_b").content == secret_b
    assert obj_store.exists(ev_b.content_hash, tenant_id="tenant_b")
    assert str(mem_b.memory_id) in vec.points
    assert str(mem_b.memory_id) in graph._memories


def test_erase_tenant_wipes_every_store_and_leaves_other_tenant_intact(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "test-pepper-at-least-16-chars")
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    get_rate_limiter().reset()

    db_path, repo, obj_store, ev_reg, vec, graph, svc, dream_queue, dream_orch = _setup(
        tmp_path
    )
    key_store = ApiKeyStore(db_path)
    _, plat_key = key_store.create_key(
        tenant_id="ops", name="plat", scopes=["platform_admin", "read", "write"]
    )
    key_store.create_key(tenant_id="tenant_a", name="ta-rw", scopes=["read", "write"])

    secret_a = "TENANT_A_PRIVATE_TOKEN_XYZ"
    ent_a = Entity(
        entity_id=EntityId.new(),
        name="Acme",
        entity_type="org",
        scope="user",
        tenant_id="tenant_a",
    )
    repo.upsert_entity(ent_a)
    graph.upsert_entity(ent_a)

    ev_a = ev_reg.prepare(secret_a.encode("utf-8"), source="test", tenant_id="tenant_a")
    mem_a = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content=secret_a,
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev_a.evidence_id,),
            scope="user",
            tenant_id="tenant_a",
            entity_ids=(ent_a.entity_id,),
        ),
        evidence=ev_a,
    )
    ev_b = ev_reg.prepare(b"tenant_b_fact", source="test", tenant_id="tenant_b")
    mem_b = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="tenant_b_fact",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev_b.evidence_id,),
            scope="user",
            tenant_id="tenant_b",
        ),
        evidence=ev_b,
    )
    dream_queue.enqueue(DreamJob(tenant_id="tenant_a", trigger_event_ids=("ev-a-1",)))
    dream_queue.enqueue(DreamJob(tenant_id="tenant_b", trigger_event_ids=("ev-b-1",)))

    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev_reg
    app.dependency_overrides[get_dream_orchestrator] = lambda: dream_orch
    try:
        client = TestClient(app)
        resp = client.delete(
            "/v1/admin/tenants/tenant_a", headers={"X-API-Key": plat_key}
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["erased"] is True
        assert data["counts"]["memories"] == 1
        assert data["counts"]["entities"] == 1
        assert data["counts"]["evidence_objects"] == 1
        assert data["counts"]["dream_jobs"] == 1
        assert data["counts"]["api_keys"] == 1
    finally:
        app.dependency_overrides.clear()

    # Check tenant_a is gone from every store
    assert repo.list_memories(tenant_id="tenant_a") == ()
    assert repo.list_entities(tenant_id="tenant_a") == ()
    assert not (tmp_path / "objects" / "tenant_a").exists()
    assert str(mem_a.memory_id) not in vec.points
    assert str(mem_a.memory_id) not in graph._memories
    assert dream_queue.list_jobs()[0].tenant_id == "tenant_b"

    # Check tombstone exists with no content
    tombstones = repo.list_erasure_tombstones(tenant_id="tenant_a")
    assert len(tombstones) == 1
    assert tombstones[0]["scope_type"] == "tenant"
    assert secret_a not in str(tombstones)

    # Check tenant_b intact
    assert repo.get(mem_b.memory_id, tenant_id="tenant_b").content == "tenant_b_fact"
    assert obj_store.exists(ev_b.content_hash, tenant_id="tenant_b")
    assert str(mem_b.memory_id) in vec.points
    assert str(mem_b.memory_id) in graph._memories

"""Tests for portable per-tenant data export (GET /v1/export)."""

from __future__ import annotations

import base64
from pathlib import Path

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.keys import ApiKeyStore
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.kernel.ids import EntityId, MemoryId
from memory_engine.kernel.models import Entity, Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_export_returns_only_authenticated_tenant_bundle_with_evidence_bytes(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "test-pepper-at-least-16-chars")
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    get_rate_limiter().reset()

    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    obj_store = ObjectStore(tmp_path / "objects")
    ev_reg = EvidenceRegistry(tmp_path / "evidence", obj_store, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)

    key_store = ApiKeyStore(db_path)
    _, key_a = key_store.create_key(
        tenant_id="tenant_a", name="a", scopes=["read", "write"]
    )
    _, key_b = key_store.create_key(
        tenant_id="tenant_b", name="b", scopes=["read", "write"]
    )

    ent_a = Entity(
        entity_id=EntityId.new(),
        name="Apollo",
        entity_type="project",
        scope="user",
        tenant_id="tenant_a",
    )
    repo.upsert_entity(ent_a)
    ev_a = ev_reg.prepare(b"raw evidence A", source="chat", tenant_id="tenant_a")
    mem_a = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Tenant A prefers dark mode",
            memory_type=MemoryType.PREFERENCE,
            evidence_ids=(ev_a.evidence_id,),
            scope="user",
            tenant_id="tenant_a",
            entity_ids=(ent_a.entity_id,),
        ),
        evidence=ev_a,
    )
    svc.archive(mem_a.memory_id, expected_version=1)

    ev_b = ev_reg.prepare(b"SECRET_TENANT_B_RAW", source="chat", tenant_id="tenant_b")
    svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="SECRET_TENANT_B_FACT",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev_b.evidence_id,),
            scope="user",
            tenant_id="tenant_b",
        ),
        evidence=ev_b,
    )

    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev_reg
    try:
        client = TestClient(app)
        resp_a = client.get(
            "/v1/export?include_evidence_bytes=true", headers={"X-API-Key": key_a}
        )
        assert resp_a.status_code == 200
        assert "attachment" in resp_a.headers.get("content-disposition", "")
        data = resp_a.json()
        assert data["tenant_id"] == "tenant_a"
        assert data["export_version"] == "1.0"
        assert len(data["memories"]) == 1
        assert data["memories"][0]["status"] == "archived"
        assert len(data["entities"]) == 1
        assert data["entities"][0]["name"] == "Apollo"
        assert len(data["domain_events"]) == 2
        assert len(data["evidence"]) == 1
        assert (
            base64.b64decode(data["evidence"][0]["content_base64"]) == b"raw evidence A"
        )
        assert "SECRET_TENANT_B" not in resp_a.text
        # Must NEVER include api_keys, key hashes, salt, or idempotency_keys
        for forbidden in ("api_keys", "key_hash", "salt", "idempotency_keys"):
            assert forbidden not in resp_a.text

        # Audit log recorded the export
        audits = key_store.list_admin_audit_logs()
        assert any(
            a["action"] == "tenant.export" and a["target_tenant_id"] == "tenant_a"
            for a in audits
        )

        # Oversized export returns 413
        monkeypatch.setenv("MEMORY_EXPORT_MAX_BYTES", "2")
        resp_big = client.get(
            "/v1/export?include_evidence_bytes=true", headers={"X-API-Key": key_a}
        )
        assert resp_big.status_code == 413
        monkeypatch.delenv("MEMORY_EXPORT_MAX_BYTES", raising=False)

        # Dedicated export rate limit returns 429
        monkeypatch.setenv("MEMORY_EXPORT_RATE_LIMIT_REQUESTS", "1")
        get_rate_limiter().reset()
        assert client.get("/v1/export", headers={"X-API-Key": key_b}).status_code == 200
        resp_rl = client.get("/v1/export", headers={"X-API-Key": key_b})
        assert resp_rl.status_code == 429
        monkeypatch.delenv("MEMORY_EXPORT_RATE_LIMIT_REQUESTS", raising=False)

        get_rate_limiter().reset()
        resp_b = client.get(
            "/v1/export?include_evidence_bytes=false", headers={"X-API-Key": key_b}
        )
        assert resp_b.status_code == 200
        assert resp_b.json()["tenant_id"] == "tenant_b"
        assert "content_base64" not in resp_b.json()["evidence"][0]
        assert "Tenant A prefers" not in resp_b.text
    finally:
        app.dependency_overrides.clear()

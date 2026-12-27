"""Tests for tenant_admin vs platform_admin separation and append-only admin_audit_log."""

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.keys import ApiKeyStore
from memory_engine.api.middleware import get_failed_auth_limiter, get_rate_limiter
from memory_engine.storage import (
    EvidenceRegistry,
    ObjectStore,
    PersistentMemoryService,
    SQLiteMemoryRepository,
)


def test_tenant_admin_isolated_from_other_tenants_and_actions_audited(
    tmp_path, monkeypatch
):
    get_rate_limiter().reset()
    get_failed_auth_limiter().reset()
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)

    root = tmp_path / "admin_roles"
    db_path = root / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    service = PersistentMemoryService(repo)
    ev = EvidenceRegistry(
        root / "evidence", ObjectStore(root / "objects"), sqlite_repository=repo
    )

    store = ApiKeyStore(db_path)
    _, plat_raw = store.create_key(
        tenant_id="platform", name="plat", scopes=("read", "write", "platform_admin")
    )
    _, ta_raw = store.create_key(
        tenant_id="tenant_a", name="ta-admin", scopes=("read", "write", "tenant_admin")
    )
    tb_id, _ = store.create_key(
        tenant_id="tenant_b", name="tb-user", scopes=("read", "write")
    )

    app.dependency_overrides[get_memory_service] = lambda: service
    app.dependency_overrides[get_evidence_registry] = lambda: ev

    try:
        with TestClient(app) as client:
            h_ta = {"X-API-Key": ta_raw}
            h_plat = {"X-API-Key": plat_raw}

            # tenant_admin CAN manage own tenant's keys
            own = client.post(
                "/v1/admin/keys",
                json={"tenant_id": "tenant_a", "name": "worker", "scopes": ["read"]},
                headers=h_ta,
            )
            assert own.status_code == 201
            own_kid = own.json()["key_id"]
            assert client.get("/v1/admin/keys", headers=h_ta).status_code == 200

            # tenant_admin CANNOT create, list, rotate, or revoke another tenant's keys
            assert (
                client.post(
                    "/v1/admin/keys",
                    json={"tenant_id": "tenant_b", "name": "evil", "scopes": ["read"]},
                    headers=h_ta,
                ).status_code
                == 403
            )
            assert (
                client.get(
                    "/v1/admin/keys", params={"tenant_id": "tenant_b"}, headers=h_ta
                ).status_code
                == 403
            )
            assert (
                client.post(f"/v1/admin/keys/{tb_id}/revoke", headers=h_ta).status_code
                == 403
            )
            assert (
                client.post(f"/v1/admin/keys/{tb_id}/rotate", headers=h_ta).status_code
                == 403
            )

            # tenant_admin CANNOT escalate to platform_admin or read platform audit log
            assert (
                client.post(
                    "/v1/admin/keys",
                    json={
                        "tenant_id": "tenant_a",
                        "name": "esc",
                        "scopes": ["platform_admin"],
                    },
                    headers=h_ta,
                ).status_code
                == 403
            )
            assert client.get("/v1/admin/audit", headers=h_ta).status_code == 403

            # platform_admin CAN inspect audit logs (contains actions, zero secrets)
            audits = client.get("/v1/admin/audit", headers=h_plat)
            assert audits.status_code == 200
            actions = [a["action"] for a in audits.json()["items"]]
            assert "key.create" in actions
            assert "key.list" in actions
            assert own.json()["raw_key"] not in audits.text
    finally:
        app.dependency_overrides.clear()
        get_rate_limiter().reset()
        get_failed_auth_limiter().reset()

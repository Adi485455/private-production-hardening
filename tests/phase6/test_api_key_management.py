"""Tests for salted-hash API keys, scopes, rotation, revocation, admin endpoints, and CLI."""

import json
import sqlite3
from contextlib import closing

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.keys import ApiKeyStore
from memory_engine.api.keys_cli import main as cli_main
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.storage import (
    EvidenceRegistry,
    ObjectStore,
    PersistentMemoryService,
    SQLiteMemoryRepository,
)


def test_salted_hash_storage_scopes_rotation_revocation_and_cli(
    tmp_path, monkeypatch, capsys
):
    get_rate_limiter().reset()
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    root = tmp_path / "keys_test"
    db_path = root / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    service = PersistentMemoryService(repo)
    ev = EvidenceRegistry(
        root / "evidence", ObjectStore(root / "objects"), sqlite_repository=repo
    )

    store = ApiKeyStore(db_path)
    admin_id, admin_raw = store.create_key(
        tenant_id="ops", name="admin", scopes=("read", "write", "admin")
    )
    read_id, read_raw = store.create_key(
        tenant_id="t1", name="reader", scopes=("read",)
    )
    write_id, write_raw = store.create_key(
        tenant_id="t1", name="writer", scopes=("read", "write")
    )

    # Plaintext keys must NEVER exist in SQLite
    with closing(sqlite3.connect(db_path)) as conn:
        rows = conn.execute("SELECT salt, key_hash FROM api_keys").fetchall()
        assert len(rows) == 3
        for salt, kh in rows:
            assert len(salt) == 32
            assert admin_raw not in kh and read_raw not in kh and write_raw not in kh

    app.dependency_overrides[get_memory_service] = lambda: service
    app.dependency_overrides[get_evidence_registry] = lambda: ev

    try:
        with TestClient(app) as client:
            # Missing key -> 401
            assert client.get("/v1/memories").status_code == 401

            # Read-only key: GET allowed, POST/admin -> 403
            assert (
                client.get("/v1/memories", headers={"X-API-Key": read_raw}).status_code
                == 200
            )
            assert (
                client.post(
                    "/v1/memories",
                    json={"content": "Should fail", "source": "s"},
                    headers={"X-API-Key": read_raw},
                ).status_code
                == 403
            )
            assert (
                client.get(
                    "/v1/admin/keys", headers={"X-API-Key": read_raw}
                ).status_code
                == 403
            )

            # Write key: POST allowed, admin -> 403
            assert (
                client.post(
                    "/v1/memories",
                    json={"content": "Tenant t1 memory", "source": "s"},
                    headers={"X-API-Key": write_raw},
                ).status_code
                == 201
            )
            assert (
                client.get(
                    "/v1/admin/keys", headers={"X-API-Key": write_raw}
                ).status_code
                == 403
            )

            # Admin key: rotate write key -> old stops working, new works
            rot = client.post(
                f"/v1/admin/keys/{write_id}/rotate", headers={"X-API-Key": admin_raw}
            )
            assert rot.status_code == 200
            new_write_id = rot.json()["key_id"]
            new_write_raw = rot.json()["raw_key"]

            assert (
                client.get("/v1/memories", headers={"X-API-Key": write_raw}).status_code
                == 401
            )
            assert (
                client.get(
                    "/v1/memories", headers={"X-API-Key": new_write_raw}
                ).status_code
                == 200
            )

            # Revoke read key -> 401
            rev = client.post(
                f"/v1/admin/keys/{read_id}/revoke", headers={"X-API-Key": admin_raw}
            )
            assert rev.status_code == 200
            assert (
                client.get("/v1/memories", headers={"X-API-Key": read_raw}).status_code
                == 401
            )

            # Admin list never leaks hashes
            listed = client.get(
                "/v1/admin/keys", headers={"X-API-Key": admin_raw}
            ).json()
            assert all(
                "key_hash" not in item and "salt" not in item
                for item in listed["items"]
            )
    finally:
        app.dependency_overrides.clear()
        get_rate_limiter().reset()

    # CLI smoke check
    assert (
        cli_main(
            ["--db", str(db_path), "create", "--tenant", "t2", "--name", "cli-key"]
        )
        == 0
    )
    out = json.loads(capsys.readouterr().out)
    assert out["raw_key"].startswith("cme_")
    assert cli_main(["--db", str(db_path), "revoke", out["key_id"]]) == 0

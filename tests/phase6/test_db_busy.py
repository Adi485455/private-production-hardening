"""Test mapping SQLite locked/busy OperationalError to 503 with error_code='db_busy'."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_sqlite_locked_error_maps_to_503_db_busy(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    get_rate_limiter().reset()

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    ev = EvidenceRegistry(
        tmp_path / "evidence", ObjectStore(tmp_path / "objects"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)

    def _locked(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(repo, "create", _locked)

    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev
    try:
        client = TestClient(app)
        resp = client.post(
            "/v1/memories",
            json={"content": "blocked write", "source": "test", "scope": "user"},
        )
        assert resp.status_code == 503
        assert resp.json()["error_code"] == "db_busy"
        assert resp.headers.get("Retry-After") == "1"
    finally:
        app.dependency_overrides.clear()

"""HTTP API test verifying a wrong or revoked TypeSafe key never returns 500."""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import (
    get_evidence_registry,
    get_memory_orchestrator,
    get_memory_service,
)
from memory_engine.api.orchestrator import MemoryOrchestrator
from memory_engine.decision.typesafe_adapter import TypeSafeJEVAdapter
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _FakeAuthError(Exception):
    status_code = 401


class _FakeBadKeyClient:
    def __init__(self, model=None) -> None:
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args) -> None:
        return None

    def system_one(self, **kwargs):
        raise _FakeAuthError("401 Unauthorized: invalid or revoked API key")


def test_wrong_or_revoked_typesafe_key_falls_back_instead_of_500(
    tmp_path: Path, monkeypatch
) -> None:
    import memory_engine.decision.typesafe_adapter as mod

    monkeypatch.setattr(
        mod,
        "_import_typesafe_sdk",
        lambda: (lambda **kw: kw, lambda **kw: kw, lambda **kw: kw, _FakeBadKeyClient),
    )
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)
    adapter = TypeSafeJEVAdapter(model="jev-test")
    orch = MemoryOrchestrator(memory_service=svc, evidence_registry=ev_reg, jev=adapter)

    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev_reg
    app.dependency_overrides[get_memory_orchestrator] = lambda: orch
    try:
        client = TestClient(app)
        resp = client.post(
            "/v1/experiences",
            json={
                "content": "User prefers dark mode.",
                "source": "chat",
                "scope": "user",
            },
        )
        assert resp.status_code == 200, resp.text
        assert resp.json()["action"] in {
            "store",
            "ignore",
            "update",
            "supersede",
            "reinforce",
            "conflict",
            "uncertain",
            "escalate",
        }
    finally:
        app.dependency_overrides.clear()

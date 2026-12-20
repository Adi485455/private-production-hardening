"""Phase 4 closeout tests: worker locked retry, dream queue limit, and behavioral SIGTERM drain."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_memory_service
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.dreaming.worker import DreamWorker
from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.index_sync_worker import IndexSyncWorker
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_index_sync_and_dream_workers_retry_on_sqlite_locked() -> None:
    calls = {"sync": 0, "dream": 0}

    class _FakeSync:
        def process_pending(self):
            calls["sync"] += 1
            if calls["sync"] < 2:
                raise sqlite3.OperationalError("database is locked")
            return type("Res", (), {"total": 1})()

    class _FakeDreamOrch:
        def run_next(self):
            calls["dream"] += 1
            if calls["dream"] < 2:
                raise sqlite3.OperationalError("database is locked")
            return object()

    assert IndexSyncWorker(_FakeSync()).run_once() == 1
    assert calls["sync"] == 2

    assert DreamWorker(_FakeDreamOrch()).run_once() is True
    assert calls["dream"] == 2


def test_dream_endpoint_respects_index_queue_depth(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    monkeypatch.setenv("MEMORY_INDEX_SYNC_MAX_QUEUE_DEPTH", "1")
    get_rate_limiter().reset()

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    svc = PersistentMemoryService(repo)
    svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="fills queue",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="default",
        )
    )

    app.dependency_overrides[get_memory_service] = lambda: svc
    try:
        client = TestClient(app)
        r1 = client.post("/v1/dream", json={})
        assert r1.status_code == 503
        assert r1.json()["error_code"] == "index_queue_full"
        r2 = client.post("/v1/dreams/run")
        assert r2.status_code == 503
        assert r2.json()["error_code"] == "index_queue_full"
    finally:
        app.dependency_overrides.clear()


def test_erasure_interrupted_is_resumed_by_fresh_service(tmp_path: Path) -> None:
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    svc = PersistentMemoryService(repo)
    m = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="interrupted erasure item",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="t1",
        )
    )
    # Leave tombstone in 'erasing' state simulating SIGTERM mid-erasure
    res = repo.erase_memory(str(m.memory_id), tenant_id="t1")
    assert res["status"] == "erasing"

    # Fresh service instance resumes and completes it
    fresh_repo = SQLiteMemoryRepository(db_path)
    fresh_svc = PersistentMemoryService(fresh_repo)
    assert fresh_svc.resume_pending_erasures() == 1
    assert fresh_repo.list_unfinished_erasures() == ()

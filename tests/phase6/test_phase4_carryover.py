"""Tests for Phase 4 carry-over items: overload, Dream heartbeat, real SDK exceptions, locked retry, retention queue limit."""

from __future__ import annotations

import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from google.genai import errors as genai_errors
from qdrant_client.http.exceptions import UnexpectedResponse

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_memory_service
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.dreaming.engine import DreamEngine
from memory_engine.dreaming.models import DreamJob, DreamJobStatus
from memory_engine.dreaming.queue import DreamQueue, StaleDreamAttemptError
from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.resilience import is_transient_error, retry_sqlite_locked
from memory_engine.retrieval import RetrievalEngine
from memory_engine.retrieval import engine as retrieval_mod
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_executor_saturation_returns_overloaded_and_counts_as_breaker_failure(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_CB_FAILURE_THRESHOLD", "1")
    retrieval_mod.reset_retrieval_breakers()
    cb = retrieval_mod.get_retrieval_breaker("vector")

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    ev = EvidenceRegistry(
        tmp_path / "evidence", ObjectStore(tmp_path / "objects"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)

    class _DummyVec:
        def search(self, query: str, **kwargs):
            return []

    # Simulate fully saturated executor semaphore
    acquired = 0
    while retrieval_mod._RETRIEVAL_QUEUE_SEM.acquire(blocking=False):
        acquired += 1
    try:
        eng = RetrievalEngine(
            memory_service=svc, evidence_registry=ev, vector_index=_DummyVec()
        )
        out = eng.retrieve("saturated query", scope="user", tenant_id="default")
        assert out.retrieval_mode == "lexical"
        assert "overloaded:vector" in out.degraded_reasons
        assert cb.state == "open"
    finally:
        for _ in range(acquired):
            retrieval_mod._RETRIEVAL_QUEUE_SEM.release()
        cb.reset()


def test_dream_heartbeat_prevents_reap_and_stale_completion_rejected(
    tmp_path: Path,
) -> None:
    dq = DreamQueue(tmp_path / "dream.sqlite3")
    dq.enqueue(DreamJob(tenant_id="t1", trigger_event_ids=("hb-1",)))
    engine = DreamEngine()
    claimed = dq.claim_next(engine)
    assert claimed is not None and claimed.attempt == 1

    # Heartbeat refreshes started_at -> reaper must NOT reclaim
    assert dq.heartbeat(claimed.job_id, attempt=claimed.attempt) is True
    assert dq.reap_stuck_jobs(lease_timeout_seconds=10.0, max_attempts=3) == 0

    # Simulate stuck job (backdate started_at past lease timeout, stop heartbeating)
    old_ts = (datetime.now(UTC) - timedelta(seconds=120)).isoformat()
    with dq._connect() as conn:
        import json

        row = conn.execute(
            "SELECT record_json FROM dream_jobs WHERE job_id = ?", (claimed.job_id,)
        ).fetchone()
        data = json.loads(row["record_json"])
        data["started_at"] = old_ts
        conn.execute(
            "UPDATE dream_jobs SET record_json = ? WHERE job_id = ?",
            (json.dumps(data), claimed.job_id),
        )

    assert dq.reap_stuck_jobs(lease_timeout_seconds=30.0, max_attempts=3) == 1
    reclaimed = dq.claim_next(engine)
    assert reclaimed is not None and reclaimed.attempt == 2

    # Stale completion from attempt 1 must be rejected
    with pytest.raises(StaleDreamAttemptError):
        dq.complete_with_result(claimed, {"ok": True})
    assert dq.get(claimed.job_id).status == DreamJobStatus.RUNNING


def test_is_transient_error_real_google_genai_and_qdrant_exceptions() -> None:
    assert (
        is_transient_error(
            genai_errors.ServerError(503, {"error": {"message": "unavailable"}})
        )
        is True
    )
    assert (
        is_transient_error(
            genai_errors.ServerError(500, {"error": {"message": "internal"}})
        )
        is True
    )
    assert (
        is_transient_error(
            genai_errors.ClientError(429, {"error": {"message": "rate limit"}})
        )
        is True
    )
    assert (
        is_transient_error(
            genai_errors.ClientError(400, {"error": {"message": "bad request"}})
        )
        is False
    )
    assert (
        is_transient_error(
            genai_errors.ClientError(403, {"error": {"message": "forbidden"}})
        )
        is False
    )

    assert (
        is_transient_error(UnexpectedResponse(503, "Service Unavailable", b"", {}))
        is True
    )
    assert (
        is_transient_error(UnexpectedResponse(500, "Internal Error", b"", {})) is True
    )
    assert (
        is_transient_error(UnexpectedResponse(429, "Too Many Requests", b"", {}))
        is True
    )
    assert is_transient_error(UnexpectedResponse(404, "Not Found", b"", {})) is False
    assert is_transient_error(UnexpectedResponse(400, "Bad Request", b"", {})) is False


def test_retry_sqlite_locked_recovers_and_retention_respects_queue_depth(
    tmp_path: Path, monkeypatch
) -> None:
    attempts = 0

    def _flaky_db():
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise sqlite3.OperationalError("database is locked")
        return "committed"

    assert retry_sqlite_locked(_flaky_db, base_delay_seconds=0.01) == "committed"
    assert attempts == 3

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
        resp = client.post(
            "/v1/admin/retention/run", json={"dry_run": False, "max_age_days": 1}
        )
        assert resp.status_code == 503
        assert resp.json()["error_code"] == "index_queue_full"
    finally:
        app.dependency_overrides.clear()

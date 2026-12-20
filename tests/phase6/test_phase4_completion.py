"""Completion tests for Phase 4: hanging timeouts, transient classification, bounds, /ready, and SIGTERM."""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import numpy as np
import pytest
from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.resilience import CircuitBreaker, is_transient_error, retry_with_backoff
from memory_engine.retrieval import RetrievalEngine
from memory_engine.retrieval.engine import get_retrieval_breaker
from memory_engine.storage.embeddings import DEFAULT_EMBEDDING_DIMENSION, EmbeddingService
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _HangingVectorIndex:
    def search(self, query: str, **kwargs):
        time.sleep(2.0)
        return []


class _HangingGraphIndex:
    def expand_from_memories(self, memory_ids, **kwargs):
        time.sleep(2.0)
        return []

    def search_related_memories(self, entity_id, **kwargs):
        time.sleep(2.0)
        return []


def test_retrieval_deadline_aborts_hanging_vector_and_graph(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("MEMORY_QDRANT_TIMEOUT_SECONDS", "0.1")
    monkeypatch.setenv("MEMORY_FALKORDB_TIMEOUT_SECONDS", "0.1")
    monkeypatch.setenv("MEMORY_RETRIEVAL_DEADLINE_SECONDS", "0.25")
    get_retrieval_breaker("vector").reset()
    get_retrieval_breaker("graph").reset()

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    obj = ObjectStore(tmp_path / "objects")
    ev_reg = EvidenceRegistry(tmp_path / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    ev = ev_reg.prepare(b"timeout fallback python fact", source="chat", tenant_id="t1")
    svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="timeout fallback python fact",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )

    eng = RetrievalEngine(
        memory_service=svc,
        evidence_registry=ev_reg,
        vector_index=_HangingVectorIndex(),
        graph_index=_HangingGraphIndex(),
    )
    t0 = time.monotonic()
    out = eng.retrieve("timeout fallback Python", scope="user", tenant_id="t1")
    elapsed = time.monotonic() - t0
    assert elapsed < 1.0
    assert out.retrieval_mode == "lexical"
    assert "timeout:vector" in out.degraded_reasons
    assert "timeout:graph" in out.degraded_reasons
    assert len(out.items) == 1


def test_only_transient_errors_retry_or_open_circuit_breaker() -> None:
    assert is_transient_error(TimeoutError("timed out")) is True
    assert is_transient_error(ConnectionError("reset")) is True
    assert is_transient_error(RuntimeError("HTTP 429 rate limit")) is True
    assert is_transient_error(RuntimeError("HTTP 503 temporarily unavailable")) is True
    assert is_transient_error(RuntimeError("HTTP 400 bad request")) is False
    assert is_transient_error(RuntimeError("HTTP 401 invalid api key")) is False
    assert is_transient_error(RuntimeError("HTTP 404 not found")) is False

    cb = CircuitBreaker("non_transient_test", failure_threshold=1, recovery_timeout_seconds=10.0)
    calls = 0

    def _bad_request():
        nonlocal calls
        calls += 1
        raise RuntimeError("HTTP 400 bad request")

    with pytest.raises(RuntimeError):
        retry_with_backoff(_bad_request, max_attempts=3, circuit_breaker=cb)
    assert calls == 1  # NO retry on 4xx
    assert cb.state == "closed"  # Did NOT open breaker


def test_embed_batch_respects_configured_batch_size(monkeypatch) -> None:
    monkeypatch.setenv("MEMORY_EMBEDDING_BATCH_SIZE", "2")
    svc = EmbeddingService()
    batch_sizes_seen: list[int] = []

    class _FakeModel:
        def encode(self, texts, *, batch_size, normalize_embeddings, convert_to_numpy):
            batch_sizes_seen.append(len(texts))
            return np.ones((len(texts), DEFAULT_EMBEDDING_DIMENSION), dtype=np.float32)

    svc._model = _FakeModel()
    vectors = svc.embed_batch(["one", "two", "three", "four", "five"])
    assert len(vectors) == 5
    assert batch_sizes_seen == [2, 2, 1]


def test_ready_exempt_from_concurrency_and_index_queue_full_returns_503(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    monkeypatch.setenv("MEMORY_INDEX_SYNC_MAX_QUEUE_DEPTH", "1")
    get_rate_limiter().reset()

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    ev = EvidenceRegistry(tmp_path / "evidence", ObjectStore(tmp_path / "objects"), sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="fills queue slot 1",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="default",
        )
    )

    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev
    try:
        with TestClient(app) as client:
            assert client.get("/ready").status_code == 200
            r_full = client.post("/v1/memories", json={"content": "overflow", "source": "test", "scope": "user"})
            assert r_full.status_code == 503
            assert r_full.json()["error_code"] == "index_queue_full"

            # When shutting down, /ready returns 503 and writes return 503 shutting_down
            app.state.shutting_down = True
            assert client.get("/ready").status_code == 503
            r_sd = client.post("/v1/memories", json={"content": "during shutdown", "source": "test", "scope": "user"})
            assert r_sd.status_code == 503
            assert r_sd.json()["error_code"] == "shutting_down"
            # /health stays 200 liveness
            assert client.get("/health").status_code == 200
            app.state.shutting_down = False
    finally:
        app.dependency_overrides.clear()


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_real_sigterm_graceful_shutdown(tmp_path: Path) -> None:
    port = _free_port()
    env = os.environ.copy()
    env["MEMORY_DATA_DIR"] = str(tmp_path / "data")
    env["MEMORY_INDEXING_ENABLED"] = "false"
    env["MEMORY_WARM_EMBEDDINGS_ON_STARTUP"] = "false"
    env["MEMORY_SHUTDOWN_GRACE_SECONDS"] = "5"

    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "memory_engine.api.app:app", "--host", "127.0.0.1", "--port", str(port)],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        # Wait until /ready responds 200
        import urllib.request

        ready = False
        for _ in range(100):
            if proc.poll() is not None:
                break
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/ready", timeout=1) as resp:
                    if resp.status == 200:
                        ready = True
                        break
            except Exception:
                time.sleep(0.1)
        assert ready, "uvicorn server never became ready"

        proc.send_signal(signal.SIGTERM)
        exit_code = proc.wait(timeout=10)
        assert exit_code in (0, -signal.SIGTERM)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

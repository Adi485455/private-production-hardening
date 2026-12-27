"""Fault-injection tests for Phase 4 resilience, circuit breakers, and graceful degradation."""

from __future__ import annotations

import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.chat_provider import ChatProviderError
from memory_engine.api.dependencies import (
    get_chat_provider,
    get_evidence_registry,
    get_memory_service,
)
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.resilience import (
    CircuitBreaker,
    CircuitOpenError,
    retry_with_backoff,
)
from memory_engine.retrieval import RetrievalEngine
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _BrokenVectorIndex:
    def __init__(self, exc: Exception) -> None:
        self.exc = exc
        self.down = True

    def search(self, query: str, **kwargs):
        if self.down:
            raise self.exc
        return [{"memory_id": kwargs.get("return_id", ""), "score": 0.9}]


class _WorkingVectorIndex:
    def __init__(self, memory_id: str) -> None:
        self.memory_id = memory_id

    def search(self, query: str, **kwargs):
        return [{"memory_id": self.memory_id, "score": 0.92}]


class _BrokenGraphIndex:
    def expand_from_memories(self, memory_ids, **kwargs):
        raise ConnectionError("FalkorDB unreachable")

    def search_related_memories(self, entity_id, **kwargs):
        raise ConnectionError("FalkorDB unreachable")


def test_circuit_breaker_opens_half_opens_and_recovers() -> None:
    cb = CircuitBreaker("test", failure_threshold=2, recovery_timeout_seconds=0.1)
    assert cb.state == "closed"

    for _ in range(2):
        with pytest.raises(TimeoutError):
            retry_with_backoff(
                lambda: (_ for _ in ()).throw(TimeoutError("boom")),
                max_attempts=1,
                circuit_breaker=cb,
            )

    assert cb.state == "open"
    with pytest.raises(CircuitOpenError):
        cb.before_call()

    time.sleep(0.12)
    assert cb.state == "half_open"
    res = retry_with_backoff(lambda: "ok", max_attempts=1, circuit_breaker=cb)
    assert res == "ok"
    assert cb.state == "closed"


def test_retry_with_backoff_recovers_on_transient_failure() -> None:
    attempts = 0

    def _flaky():
        nonlocal attempts
        attempts += 1
        if attempts < 2:
            raise TimeoutError("transient timeout")
        return "recovered"

    assert (
        retry_with_backoff(_flaky, max_attempts=3, base_delay_seconds=0.01)
        == "recovered"
    )
    assert attempts == 2


def test_retrieval_degrades_qdrant_down_graph_down_and_embedding_failure(
    tmp_path: Path,
) -> None:
    from memory_engine.retrieval.engine import reset_retrieval_breakers

    reset_retrieval_breakers()
    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    obj = ObjectStore(tmp_path / "objects")
    ev_reg = EvidenceRegistry(tmp_path / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)

    ev = ev_reg.prepare(
        b"python resilience testing guide", source="doc", tenant_id="t1"
    )
    mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="python resilience testing guide",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )

    # 1. Qdrant down -> lexical fallback (no 500)
    eng_qdrant_down = RetrievalEngine(
        memory_service=svc,
        evidence_registry=ev_reg,
        vector_index=_BrokenVectorIndex(ConnectionError("Qdrant down")),
        graph_index=_BrokenGraphIndex(),
    )
    out1 = eng_qdrant_down.retrieve("python resilience", scope="user", tenant_id="t1")
    assert out1.retrieval_mode == "lexical"
    assert any("vector_unavailable" in r for r in out1.degraded_reasons)
    assert any("graph_unavailable" in r for r in out1.degraded_reasons)
    assert len(out1.items) == 1
    assert out1.items[0].memory.memory_id == mem.memory_id

    # 2. Graph down only -> vector_only (no 500)
    eng_graph_down = RetrievalEngine(
        memory_service=svc,
        evidence_registry=ev_reg,
        vector_index=_WorkingVectorIndex(str(mem.memory_id)),
        graph_index=_BrokenGraphIndex(),
    )
    out2 = eng_graph_down.retrieve("python resilience", scope="user", tenant_id="t1")
    assert out2.retrieval_mode == "vector_only"
    assert any("graph_unavailable" in r for r in out2.degraded_reasons)
    assert len(out2.items) == 1

    # 3. Embedding load failure -> lexical fallback
    eng_emb_down = RetrievalEngine(
        memory_service=svc,
        evidence_registry=ev_reg,
        vector_index=_BrokenVectorIndex(RuntimeError("model load failed")),
        graph_index=None,
    )
    out3 = eng_emb_down.retrieve("python resilience", scope="user", tenant_id="t1")
    assert out3.retrieval_mode == "lexical"
    assert len(out3.items) == 1


def test_chat_provider_errors_return_503_with_error_code_and_lifespan_sets_ready(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    get_rate_limiter().reset()

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    obj = ObjectStore(tmp_path / "objects")
    ev_reg = EvidenceRegistry(tmp_path / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)

    class _DownProvider:
        provider_name = "gemini"

        def generate(self, *, system_prompt: str, user_prompt: str) -> str:
            raise ChatProviderError("upstream down")

    class _OpenCircuitProvider:
        provider_name = "gemini"

        def generate(self, *, system_prompt: str, user_prompt: str) -> str:
            raise CircuitOpenError("chat:gemini", 12.0)

    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev_reg
    try:
        app.dependency_overrides[get_chat_provider] = lambda: _DownProvider()
        with TestClient(app) as client:
            assert app.state.ready is True
            r1 = client.post("/v1/chat", json={"message": "hello", "scope": "user"})
            assert r1.status_code == 503
            assert r1.json()["error_code"] == "provider_unavailable"

            app.dependency_overrides[get_chat_provider] = lambda: _OpenCircuitProvider()
            r2 = client.post("/v1/chat", json={"message": "hello", "scope": "user"})
            assert r2.status_code == 503
            assert r2.json()["error_code"] == "circuit_open"
            assert "Retry-After" in r2.headers
        assert app.state.ready is False
    finally:
        app.dependency_overrides.clear()

"""Final Phase 4 verification: real TCP timeouts, bounded pool, auth concurrency, db_busy, Dream cap, real SDK exceptions."""

from __future__ import annotations

import socket
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
import redis.exceptions as redis_exc
from falkordb import FalkorDB
from fastapi.testclient import TestClient
from qdrant_client import QdrantClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.keys import ApiKeyStore
from memory_engine.api.middleware import get_failed_auth_limiter, get_rate_limiter
from memory_engine.dreaming.candidate_selector import DreamCandidateSelector
from memory_engine.dreaming.config import DreamConfig
from memory_engine.dreaming.models import DreamJob
from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.resilience import is_transient_error
from memory_engine.retrieval import RetrievalEngine
from memory_engine.retrieval.engine import get_retrieval_breaker
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.migrations import configured_synchronous_mode
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def _start_blackhole_tcp_server() -> tuple[int, threading.Event, threading.Thread]:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)
    srv.settimeout(0.2)
    port = srv.getsockname()[1]
    stop = threading.Event()
    conns: list[socket.socket] = []

    def _accept_loop() -> None:
        while not stop.is_set():
            try:
                conn, _ = srv.accept()
                conns.append(conn)
            except TimeoutError:
                continue
            except OSError:
                break
        for c in conns:
            try:
                c.close()
            except OSError:
                pass
        srv.close()

    t = threading.Thread(target=_accept_loop, daemon=True)
    t.start()
    return port, stop, t


def test_real_qdrant_and_falkordb_clients_timeout_on_hanging_tcp_server() -> None:
    port, stop, thread = _start_blackhole_tcp_server()
    try:
        qclient = QdrantClient(
            url=f"http://127.0.0.1:{port}", timeout=0.25, check_compatibility=False
        )
        t0 = time.monotonic()
        try:
            qclient.get_collections()
        except Exception as exc:
            assert is_transient_error(exc) or "timeout" in str(exc).lower()
        assert (time.monotonic() - t0) < 3.0

        t1 = time.monotonic()
        try:
            fdb = FalkorDB(
                host="127.0.0.1",
                port=port,
                socket_connect_timeout=0.25,
                socket_timeout=0.25,
            )
            fdb.select_graph("g").query("RETURN 1")
        except Exception as exc:
            assert is_transient_error(exc)
        assert (time.monotonic() - t1) < 3.0
    finally:
        stop.set()
        thread.join(timeout=2)


def test_bounded_executor_keeps_thread_count_bounded_during_hangs(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_QDRANT_TIMEOUT_SECONDS", "0.05")
    monkeypatch.setenv("MEMORY_RETRIEVAL_DEADLINE_SECONDS", "0.1")
    monkeypatch.setenv("MEMORY_CB_FAILURE_THRESHOLD", "2")
    get_retrieval_breaker("vector").reset()

    class _SlowVec:
        def search(self, query: str, **kwargs):
            time.sleep(0.3)
            return []

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    ev = EvidenceRegistry(
        tmp_path / "evidence", ObjectStore(tmp_path / "objects"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)
    eng = RetrievalEngine(
        memory_service=svc, evidence_registry=ev, vector_index=_SlowVec()
    )

    baseline_threads = threading.active_count()
    for _ in range(10):
        out = eng.retrieve("hang test", scope="user", tenant_id="default")
        assert out.retrieval_mode == "lexical"
    assert threading.active_count() <= baseline_threads + 10
    assert get_retrieval_breaker("vector").state == "open"


def test_auth_32_concurrent_threads_and_immediate_revocation(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "test-pepper-at-least-16-chars")
    store = ApiKeyStore(tmp_path / "memories.sqlite3")
    kid, valid_key = store.create_key(tenant_id="t1", name="k1")

    def _check(i: int) -> bool:
        if i % 3 == 0:
            return store.verify_key(valid_key) is not None
        if i % 3 == 1:
            return store.verify_key(f"cme_{kid}_wrongsecret{i}") is None
        return store.verify_key(f"cme_deadbeefdeadbeef_bad{i}") is None

    with ThreadPoolExecutor(max_workers=32) as ex:
        results = list(ex.map(_check, range(320)))
    assert all(results)

    assert store.revoke_key(kid) is True
    assert store.verify_key(valid_key) is None
    store.close()


def test_middleware_db_busy_returns_503_in_idempotency_and_quota(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    monkeypatch.setenv("MEMORY_TENANT_MAX_REQUESTS_PER_DAY", "100")
    get_rate_limiter().reset()
    get_failed_auth_limiter().reset()

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    ev = EvidenceRegistry(
        tmp_path / "evidence", ObjectStore(tmp_path / "objects"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)

    def _locked(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev
    try:
        client = TestClient(app)
        monkeypatch.setattr(repo, "check_and_increment_daily_quota", _locked)
        r_quota = client.get("/v1/memories")
        assert r_quota.status_code == 503
        assert r_quota.json()["error_code"] == "db_busy"
        assert r_quota.headers.get("Retry-After") == "1"

        monkeypatch.undo()
        monkeypatch.setenv("MEMORY_TENANT_MAX_REQUESTS_PER_DAY", "0")
        monkeypatch.setattr(repo, "claim_idempotency_key", _locked)
        r_idem = client.post(
            "/v1/memories",
            json={"content": "busy idem", "source": "t", "scope": "user"},
            headers={"Idempotency-Key": "k-busy"},
        )
        assert r_idem.status_code == 503
        assert r_idem.json()["error_code"] == "db_busy"
    finally:
        app.dependency_overrides.clear()


def test_dream_max_candidates_bounds_5000_memories(monkeypatch) -> None:
    monkeypatch.setenv("MEMORY_DREAM_MAX_CANDIDATES", "50")
    ev_id = EvidenceId.new()
    memories = [
        Memory(
            memory_id=MemoryId.new(),
            content=f"Memory item {i}",
            memory_type=MemoryType.EPISODIC,
            evidence_ids=(ev_id,),
            scope="user",
            tenant_id="t1",
        )
        for i in range(5000)
    ]
    selector = DreamCandidateSelector(config=DreamConfig(max_memories_per_job=500))
    selected = selector.select(memories, DreamJob(tenant_id="t1"))
    assert len(selected) == 50


def test_real_sdk_exceptions_and_phase1_synchronous_default(monkeypatch) -> None:
    monkeypatch.delenv("MEMORY_SQLITE_SYNCHRONOUS", raising=False)
    assert configured_synchronous_mode() == "FULL"

    assert is_transient_error(httpx.ReadTimeout("read timed out")) is True
    assert is_transient_error(httpx.ConnectError("connection refused")) is True
    assert (
        is_transient_error(redis_exc.TimeoutError("Timeout reading from socket"))
        is True
    )
    assert is_transient_error(redis_exc.ConnectionError("Error connecting")) is True
    assert is_transient_error(redis_exc.ResponseError("WRONGTYPE Operation")) is False


def test_index_queue_depth_blocks_patch_updates(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    monkeypatch.setenv("MEMORY_INDEX_SYNC_MAX_QUEUE_DEPTH", "1")
    get_rate_limiter().reset()

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    ev = EvidenceRegistry(
        tmp_path / "evidence", ObjectStore(tmp_path / "objects"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)
    m1 = svc.create(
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
    app.dependency_overrides[get_evidence_registry] = lambda: ev
    try:
        client = TestClient(app)
        r_patch = client.patch(
            f"/v1/memories/{m1.memory_id}",
            json={"expected_version": 1, "content": "blocked update"},
        )
        assert r_patch.status_code == 503
        assert r_patch.json()["error_code"] == "index_queue_full"
    finally:
        app.dependency_overrides.clear()

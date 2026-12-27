"""Tests for per-tenant quotas, pluggable RateLimitStore, log redaction, and prod secret guard."""

import logging

import pytest
from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.logging_config import RedactingFilter, redact_secrets
from memory_engine.api.middleware import (
    InMemoryRateLimiter,
    RateLimitStore,
    get_rate_limiter,
)
from memory_engine.storage import (
    EvidenceRegistry,
    ObjectStore,
    PersistentMemoryService,
    SQLiteMemoryRepository,
)


def test_rate_limiter_satisfies_protocol():
    assert isinstance(InMemoryRateLimiter(), RateLimitStore)


def test_per_tenant_memory_and_daily_request_quotas(tmp_path, monkeypatch):
    get_rate_limiter().reset()
    monkeypatch.setenv(
        "MEMORY_API_KEYS", "t_one:key-1-strong-secret,t_two:key-2-strong-secret"
    )
    monkeypatch.setenv("MEMORY_TENANT_MAX_MEMORIES", "1")
    monkeypatch.setenv("MEMORY_TENANT_MAX_REQUESTS_PER_DAY", "3")

    root = tmp_path / "quotas"
    repo = SQLiteMemoryRepository(root / "memories.sqlite3")
    service = PersistentMemoryService(repo)
    ev = EvidenceRegistry(
        root / "evidence", ObjectStore(root / "objects"), sqlite_repository=repo
    )
    app.dependency_overrides[get_memory_service] = lambda: service
    app.dependency_overrides[get_evidence_registry] = lambda: ev

    try:
        with TestClient(app) as client:
            h1 = {"X-API-Key": "key-1-strong-secret"}
            h2 = {"X-API-Key": "key-2-strong-secret"}

            assert (
                client.post(
                    "/v1/memories", json={"content": "M1", "source": "s"}, headers=h1
                ).status_code
                == 201
            )
            # Second memory for t_one hits max_memories=1 -> 429
            q_mem = client.post(
                "/v1/memories", json={"content": "M2", "source": "s"}, headers=h1
            )
            assert q_mem.status_code == 429
            assert int(q_mem.headers["Retry-After"]) >= 1

            # Tenant t_two still has its own quota
            assert (
                client.post(
                    "/v1/memories", json={"content": "T2 M1", "source": "s"}, headers=h2
                ).status_code
                == 201
            )

            # Third request for t_one (GET) succeeds, fourth hits daily quota=3 -> 429
            assert client.get("/v1/memories", headers=h1).status_code == 200
            q_day = client.get("/v1/memories", headers=h1)
            assert q_day.status_code == 429
            assert int(q_day.headers["Retry-After"]) >= 1
    finally:
        app.dependency_overrides.clear()
        get_rate_limiter().reset()


def test_log_redaction_scrubs_secrets(monkeypatch, caplog):
    monkeypatch.setenv("GEMINI_API_KEY", "super-secret-gemini-value")
    lgr = logging.getLogger("test.redact")
    lgr.addFilter(RedactingFilter())
    with caplog.at_level(logging.INFO, logger="test.redact"):
        lgr.info(
            "Token cme_abc123_xyz and Bearer myjwt.tok.sig and key super-secret-gemini-value"
        )
    assert "cme_abc123_xyz" not in caplog.text
    assert "myjwt.tok.sig" not in caplog.text
    assert "super-secret-gemini-value" not in caplog.text
    assert "[REDACTED]" in redact_secrets("gsk_test12345")


def test_production_startup_refuses_empty_or_weak_keys(tmp_path, monkeypatch):
    monkeypatch.setenv("MEMORY_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("MEMORY_ENV", "production")
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    with pytest.raises(RuntimeError, match="MEMORY_ENV=production requires"):
        with TestClient(app):
            pass

    monkeypatch.setenv("MEMORY_KEY_PEPPER", "valid-production-pepper-1234")
    monkeypatch.setenv("MEMORY_API_KEYS", "changeme")
    with pytest.raises(RuntimeError, match="weak or short"), TestClient(app):
        pass


def test_concurrent_writers_never_exceed_atomic_memory_quota(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    from memory_engine.api.orchestrator import MemoryOrchestrator
    from memory_engine.storage.canonical_repository import TenantQuotaExceededError

    monkeypatch.setenv("MEMORY_TENANT_MAX_MEMORIES", "3")
    root = tmp_path / "atomic_quota"
    repo = SQLiteMemoryRepository(root / "memories.sqlite3")
    service = PersistentMemoryService(repo)
    ev = EvidenceRegistry(
        root / "evidence", ObjectStore(root / "objects"), sqlite_repository=repo
    )

    def write_one(i: int) -> str:
        orch = MemoryOrchestrator(service, ev)
        try:
            res = orch.process(
                f"Alpha{i} Bravo{i} Charlie{i}",
                source="t",
                scope="user",
                tenant_id="quota_t",
            )
            return res.action
        except TenantQuotaExceededError:
            return "quota_exceeded"

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(write_one, range(10)))

    assert repo.count_tenant_memories("quota_t") == 3
    assert outcomes.count("store") == 3
    assert outcomes.count("quota_exceeded") == 7

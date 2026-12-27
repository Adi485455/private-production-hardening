"""Tests for HMAC-SHA256+pepper key verification performance and pre-hash failed-auth rate limiting."""

import time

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


def test_1000_invalid_keys_no_cpu_amplification_and_pre_hash_rate_limit(
    tmp_path, monkeypatch
):
    get_rate_limiter().reset()
    get_failed_auth_limiter().reset()
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "test-pepper-at-least-16-chars")

    root = tmp_path / "perf_keys"
    db_path = root / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    service = PersistentMemoryService(repo)
    ev = EvidenceRegistry(
        root / "evidence", ObjectStore(root / "objects"), sqlite_repository=repo
    )
    store = ApiKeyStore(db_path)
    kid, valid_raw = store.create_key(tenant_id="t1", name="k1")

    # 1000 invalid key verifications via HMAC-SHA256 should take well under 0.5s
    t0 = time.perf_counter()
    for i in range(1000):
        assert store.verify_key(f"cme_{kid}_invalid{i}") is None
    invalid_elapsed = time.perf_counter() - t0
    assert invalid_elapsed < 0.5

    # Pre-hash failed-auth IP rate limit blocks brute-force with 429 before hashing
    monkeypatch.setenv("MEMORY_FAILED_AUTH_RATE_LIMIT", "3")
    app.dependency_overrides[get_memory_service] = lambda: service
    app.dependency_overrides[get_evidence_registry] = lambda: ev
    try:
        with TestClient(app) as client:
            for _ in range(3):
                assert (
                    client.get(
                        "/v1/memories", headers={"X-API-Key": f"cme_{kid}_wrong"}
                    ).status_code
                    == 401
                )
            blocked = client.get("/v1/memories", headers={"X-API-Key": valid_raw})
            assert blocked.status_code == 429
            assert int(blocked.headers["Retry-After"]) >= 1
    finally:
        app.dependency_overrides.clear()
        get_rate_limiter().reset()
        get_failed_auth_limiter().reset()

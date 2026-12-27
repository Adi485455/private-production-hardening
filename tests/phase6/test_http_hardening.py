"""Tests for HTTP hardening: size limits, security headers, prod docs, trusted proxies, error shape."""

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.storage import (
    EvidenceRegistry,
    ObjectStore,
    PersistentMemoryService,
    SQLiteMemoryRepository,
)


def test_http_hardening_headers_size_limit_prod_docs_and_trusted_proxies(
    tmp_path, monkeypatch
):
    get_rate_limiter().reset()
    root = tmp_path / "http_hard"
    repo = SQLiteMemoryRepository(root / "memories.sqlite3")
    service = PersistentMemoryService(repo)
    ev = EvidenceRegistry(
        root / "evidence", ObjectStore(root / "objects"), sqlite_repository=repo
    )
    app.dependency_overrides[get_memory_service] = lambda: service
    app.dependency_overrides[get_evidence_registry] = lambda: ev

    try:
        with TestClient(app) as client:
            # 1. Security headers present
            h = client.get("/health")
            assert h.headers["X-Content-Type-Options"] == "nosniff"
            assert h.headers["X-Frame-Options"] == "DENY"
            assert h.headers["Referrer-Policy"] == "no-referrer"

            m = client.get("/v1/memories")
            assert m.headers["Cache-Control"] == "no-store"

            # 2. Request body size cap -> 413
            monkeypatch.setenv("MEMORY_MAX_REQUEST_BYTES", "1024")
            big = client.post(
                "/v1/memories", json={"content": "x" * 2048, "source": "s"}
            )
            assert big.status_code == 413

            # 3. Production mode disables /docs and /openapi.json
            monkeypatch.setenv("MEMORY_ENV", "production")
            assert client.get("/docs").status_code == 404
            assert client.get("/openapi.json").status_code == 404

            # 4. Untrusted proxy cannot spoof X-Forwarded-For in production
            get_rate_limiter().reset()
            monkeypatch.setenv("MEMORY_RATE_LIMIT_REQUESTS", "1")
            monkeypatch.setenv("MEMORY_RATE_LIMIT_WINDOW_SECONDS", "60")
            assert (
                client.get(
                    "/v1/memories", headers={"X-Forwarded-For": "1.1.1.1"}
                ).status_code
                == 200
            )
            # Even with a different spoofed X-Forwarded-For, direct IP 'testclient' is rate-limited
            assert (
                client.get(
                    "/v1/memories", headers={"X-Forwarded-For": "2.2.2.2"}
                ).status_code
                == 429
            )

            # 5. Trusted proxy picks rightmost untrusted hop, ignoring spoofed leftmost IPs
            get_rate_limiter().reset()
            monkeypatch.setenv("MEMORY_TRUSTED_PROXIES", "testclient,10.0.0.1")
            assert (
                client.get(
                    "/v1/memories",
                    headers={"X-Forwarded-For": "9.9.9.9, 198.51.100.5, 10.0.0.1"},
                ).status_code
                == 200
            )
            assert (
                client.get(
                    "/v1/memories",
                    headers={"X-Forwarded-For": "8.8.8.8, 198.51.100.5, 10.0.0.1"},
                ).status_code
                == 429
            )
    finally:
        app.dependency_overrides.clear()
        get_rate_limiter().reset()

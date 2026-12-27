"""Verifications for 500/HTTPException pass-through, prod Studio UI, and traceback/QS redaction."""

import logging
from uuid import uuid4

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.logging_config import RedactingFilter, redact_secrets
from memory_engine.api.middleware import get_failed_auth_limiter, get_rate_limiter
from memory_engine.storage import (
    EvidenceRegistry,
    ObjectStore,
    PersistentMemoryService,
    SQLiteMemoryRepository,
)


def test_http_exceptions_pass_through_and_prod_studio_ui_works(tmp_path, monkeypatch):
    get_rate_limiter().reset()
    get_failed_auth_limiter().reset()
    monkeypatch.setenv("MEMORY_ENV", "production")
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "prod-pepper-1234567890")
    monkeypatch.setenv("MEMORY_API_KEYS", "t_prod:prod-key-1234567890")
    monkeypatch.setenv("MEMORY_DATA_DIR", str(tmp_path))

    root = tmp_path / "prod_ui"
    repo = SQLiteMemoryRepository(root / "memories.sqlite3")
    service = PersistentMemoryService(repo)
    ev = EvidenceRegistry(
        root / "evidence", ObjectStore(root / "objects"), sqlite_repository=repo
    )
    app.dependency_overrides[get_memory_service] = lambda: service
    app.dependency_overrides[get_evidence_registry] = lambda: ev

    try:
        with TestClient(app) as client:
            # HTTPException passes through (400, 404), NOT turned into 500
            hdr = {"X-API-Key": "prod-key-1234567890"}
            assert client.get("/v1/memories/not-a-uuid", headers=hdr).status_code == 400
            assert client.get(f"/v1/memories/{uuid4()}", headers=hdr).status_code == 404

            # Studio UI loads under MEMORY_ENV=production with security headers
            ui = client.get("/")
            assert ui.status_code == 200
            assert ui.headers["X-Content-Type-Options"] == "nosniff"
            assert ui.headers["X-Frame-Options"] == "DENY"
            assert "apiFetch" in ui.text

            # UI's /v1/memories/stats call succeeds with X-API-Key
            stats = client.get("/v1/memories/stats", headers=hdr)
            assert stats.status_code == 200
    finally:
        app.dependency_overrides.clear()
        get_rate_limiter().reset()
        get_failed_auth_limiter().reset()


def test_redacting_filter_scrubs_tracebacks_and_query_strings(caplog):
    assert "secret123" not in redact_secrets("GET /cb?api_key=secret123&token=tok999")
    assert "api_key=[REDACTED]" in redact_secrets(
        "GET /cb?api_key=secret123&token=tok999"
    )
    assert "token=[REDACTED]" in redact_secrets(
        "GET /cb?api_key=secret123&token=tok999"
    )

    lgr = logging.getLogger("test.tb_redact")
    lgr.addFilter(RedactingFilter())
    with caplog.at_level(logging.ERROR, logger="test.tb_redact"):
        try:
            raise RuntimeError(
                "Upstream failed at https://api.example.com?api_key=leakMe999 with cme_abc_def"
            )
        except RuntimeError:
            lgr.exception("Request error")

    assert "leakMe999" not in caplog.text
    assert "cme_abc_def" not in caplog.text
    assert "[REDACTED]" in caplog.text

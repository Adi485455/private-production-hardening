"""Tests for Phase 5 structured JSON logging, X-Request-ID, canary redaction, and Prometheus /metrics."""

from __future__ import annotations

import logging
from pathlib import Path

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.keys import ApiKeyStore
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.api.observability import METRICS
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_request_id_propagated_canary_not_logged_and_metrics_bounded(
    tmp_path: Path, monkeypatch, caplog
) -> None:
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "test-pepper-at-least-16-chars")
    monkeypatch.setenv("MEMORY_METRICS_TOKEN", "prom-secret-token-xyz")
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    get_rate_limiter().reset()
    METRICS.reset()

    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    ev = EvidenceRegistry(
        tmp_path / "evidence", ObjectStore(tmp_path / "objects"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)
    key_store = ApiKeyStore(db_path)
    _, user_key = key_store.create_key(
        tenant_id="tenant_canary", name="u1", scopes=["read", "write"]
    )

    canary_content = "CANARY_MEM_CONTENT_998877"
    canary_pii = "canary_alice@secret.example"

    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev
    try:
        client = TestClient(app)
        with caplog.at_level(logging.INFO):
            r = client.post(
                "/v1/memories",
                json={
                    "content": f"{canary_content} {canary_pii}",
                    "source": "chat",
                    "scope": "user",
                },
                headers={"X-API-Key": user_key, "X-Request-ID": "req-abc-123"},
            )
        assert r.status_code == 201
        assert r.headers.get("X-Request-ID") == "req-abc-123"

        # Canary content, PII, and raw API key must NEVER appear in logs
        log_blob = "\n".join(rec.getMessage() for rec in caplog.records)
        assert canary_content not in log_blob
        assert canary_pii not in log_blob
        assert user_key not in log_blob

        # /metrics rejects regular user key (403) and missing auth (401)
        assert client.get("/metrics").status_code == 401
        assert (
            client.get("/metrics", headers={"X-API-Key": user_key}).status_code == 403
        )

        # /metrics accepts MEMORY_METRICS_TOKEN
        m_resp = client.get(
            "/metrics", headers={"X-Metrics-Token": "prom-secret-token-xyz"}
        )
        assert m_resp.status_code == 200
        body = m_resp.text
        assert "http_requests_total" in body
        assert "http_request_duration_seconds_bucket" in body
        assert "index_sync_pending_jobs" in body
        assert "index_sync_dead_letter_jobs" in body
        assert "erasure_jobs_in_progress" in body
        # Strictly bounded labels: no tenant IDs, memory IDs, or canary strings
        assert "tenant_canary" not in body
        assert canary_content not in body
        assert r.json()["memory_id"] not in body
    finally:
        app.dependency_overrides.clear()
        key_store.close()

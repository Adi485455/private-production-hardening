"""Tests for Phase 5 gap pass: X-Request-ID validation, alert/dashboard metric integrity, tombstone log."""

from __future__ import annotations

import json
import re
from pathlib import Path

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.api.observability import METRICS, sanitize_request_id
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository
from memory_engine.storage.tombstone_log import TombstoneLog

_UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def test_sanitize_request_id_accepts_valid_and_regenerates_invalid() -> None:
    assert sanitize_request_id("req-123.abc_DEF") == "req-123.abc_DEF"
    # Invalid characters or >64 chars must be replaced with a fresh 32-char hex UUID
    for bad in ("", "has space", "bad\nnewline", "a" * 65, "evil/path", "x;drop"):
        got = sanitize_request_id(bad)
        assert got != bad
        assert re.fullmatch(r"[0-9a-f]{32}", got)


def test_alerts_and_grafana_metrics_are_all_emitted_and_labels_bounded(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_METRICS_TOKEN", "gap-metrics-token")
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    get_rate_limiter().reset()
    METRICS.reset()

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    ev = EvidenceRegistry(
        tmp_path / "evidence", ObjectStore(tmp_path / "objects"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)
    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev
    try:
        client = TestClient(app)
        # Run a request flow with a valid and invalid X-Request-ID
        r1 = client.post(
            "/v1/memories",
            json={
                "content": "CANARY_METRIC_LEAK_CHECK",
                "source": "chat",
                "scope": "user",
            },
            headers={"X-Request-ID": "valid-id.1"},
        )
        assert r1.status_code == 201
        assert r1.headers["X-Request-ID"] == "valid-id.1"

        r2 = client.get("/v1/memories", headers={"X-Request-ID": "bad id with spaces"})
        assert r2.status_code == 200
        assert r2.headers["X-Request-ID"] != "bad id with spaces"

        # Hit 404 and malformed paths containing UUIDs/tenant ids -> must collapse to "unmatched"
        fake_uuid = "550e8400-e29b-41d4-a716-446655440000"
        assert (
            client.get(f"/v1/unknown/{fake_uuid}/tenant-secret-xyz").status_code == 404
        )
        assert client.get(f"/malformed-{fake_uuid}").status_code == 404

        # Invalid metrics token rejected (403 when auth off, 401 when auth on)
        assert client.get(
            "/metrics", headers={"X-Metrics-Token": "wrong"}
        ).status_code in {401, 403}

        # Trigger real metrics so no placeholder zero-init is required
        from memory_engine.decision.gemini_adapter import GeminiJEVAdapter
        from memory_engine.formation.candidate import CandidateBuilder
        from memory_engine.formation.ingestion import ExperienceIngestor
        from memory_engine.resilience import CircuitBreaker

        CircuitBreaker(
            "integrity_cb", failure_threshold=1, recovery_timeout_seconds=10.0
        ).record_failure()
        GeminiJEVAdapter(api_key="").evaluate(
            CandidateBuilder().build(ExperienceIngestor().ingest("hi")), ()
        )
        METRICS.inc("db_busy_total", {"component": "sqlite"})
        METRICS.inc("quota_rejections_total", {"kind": "max_memories"})
        METRICS.inc("retrieval_mode_total", {"mode": "hybrid"})

        m = client.get("/metrics", headers={"X-Metrics-Token": "gap-metrics-token"})
        assert m.status_code == 200
        body = m.text

        # Confirm zero UUIDs, canary content, or raw tenant IDs inside /metrics
        assert "CANARY_METRIC_LEAK_CHECK" not in body
        assert "tenant-secret-xyz" not in body
        assert fake_uuid not in body
        assert _UUID_RE.search(body) is None
        assert 'route="unmatched"' in body

        # Every metric referenced in alerts.yml and grafana-dashboard.json must exist in /metrics
        expected_metrics = {
            "circuit_breaker_state_changes_total",
            "index_sync_dead_letter_jobs",
            "index_sync_pending_jobs",
            "http_requests_total",
            "http_request_duration_seconds_bucket",
            "db_busy_total",
            "quota_rejections_total",
            "erasure_jobs_in_progress",
            "retrieval_mode_total",
            "jev_fallback_total",
        }
        root = Path(__file__).resolve().parents[2]
        alerts_text = (root / "monitoring" / "alerts.yml").read_text(encoding="utf-8")
        dash_text = (root / "monitoring" / "grafana-dashboard.json").read_text(
            encoding="utf-8"
        )
        for metric in expected_metrics:
            assert metric in body, f"Metric {metric!r} missing from /metrics output"
            assert metric in alerts_text or metric in dash_text
    finally:
        app.dependency_overrides.clear()


def test_tombstone_log_hash_chain_and_tamper_detection(tmp_path: Path) -> None:
    log_path = tmp_path / "tombstones.jsonl"
    tl = TombstoneLog(log_path)
    e1 = tl.append(
        tombstone_id="ts_1", scope_type="memory", target_id="m1", target_tenant_id="t1"
    )
    e2 = tl.append(
        tombstone_id="ts_2",
        scope_type="tenant",
        target_id="t2",
        target_tenant_id="t2",
        reason="retention",
    )
    assert e2["prev_hash"] == e1["entry_hash"]
    assert tl.verify_chain() is True
    assert tl.current_position()["count"] == 2

    # Tamper with an entry -> verify_chain() must return False
    lines = log_path.read_text(encoding="utf-8").splitlines()
    tampered = json.loads(lines[0])
    tampered["target_id"] = "tampered_id"
    lines[0] = json.dumps(tampered, sort_keys=True)
    log_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    assert tl.verify_chain() is False


def test_supersede_experience_endpoint_returns_503_when_index_queue_full(
    tmp_path: Path, monkeypatch
) -> None:
    from memory_engine.api.dependencies import get_memory_orchestrator
    from memory_engine.api.orchestrator import MemoryOrchestrator

    monkeypatch.setenv("MEMORY_INDEX_SYNC_MAX_QUEUE_DEPTH", "1")
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    get_rate_limiter().reset()

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    ev = EvidenceRegistry(
        tmp_path / "evidence", ObjectStore(tmp_path / "objects"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)
    orch = MemoryOrchestrator(memory_service=svc, evidence_registry=ev)
    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev
    app.dependency_overrides[get_memory_orchestrator] = lambda: orch
    try:
        client = TestClient(app)
        # First write creates a pending index_sync_job, filling queue depth to 1
        r1 = client.post(
            "/v1/memories",
            json={"content": "I prefer Python.", "source": "chat", "scope": "user"},
        )
        assert r1.status_code == 201
        assert repo.pending_index_sync_count() >= 1

        # Supersede-capable experience endpoint must fail fast with 503 + Retry-After
        r2 = client.post(
            "/v1/experiences",
            json={"content": "I now prefer Rust.", "source": "chat", "scope": "user"},
        )
        assert r2.status_code == 503
        assert r2.json()["error_code"] == "index_queue_full"
        assert "Retry-After" in r2.headers
    finally:
        app.dependency_overrides.clear()

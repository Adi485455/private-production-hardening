"""Tests verifying Prometheus metrics are incremented by REAL conditions (no zero placeholders)."""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.chat_provider import GeminiChatProvider
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.api.observability import METRICS
from memory_engine.decision.gemini_adapter import GeminiJEVAdapter
from memory_engine.dreaming.engine import DreamEngine
from memory_engine.dreaming.models import DreamJob
from memory_engine.dreaming.queue import DreamQueue
from memory_engine.formation.candidate import CandidateBuilder
from memory_engine.formation.ingestion import ExperienceIngestor
from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.resilience import CircuitBreaker
from memory_engine.retrieval import RetrievalEngine
from memory_engine.retrieval.engine import reset_retrieval_breakers
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_real_conditions_increment_every_operational_metric(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_METRICS_TOKEN", "real-metrics-tok")
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    monkeypatch.setenv("MEMORY_TENANT_MAX_MEMORIES", "1")
    get_rate_limiter().reset()
    reset_retrieval_breakers()
    METRICS.reset()

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    ev = EvidenceRegistry(
        tmp_path / "evidence", ObjectStore(tmp_path / "objects"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)

    # 1. Qdrant down -> retrieval_mode_total{mode="lexical"} + retrieval_degraded_total
    class _BrokenVec:
        def search(self, query: str, **kwargs):
            raise ConnectionError("Qdrant down")

    eng = RetrievalEngine(
        memory_service=svc, evidence_registry=ev, vector_index=_BrokenVec()
    )
    eng.retrieve("metrics test", scope="user", tenant_id="default")

    # 2. Circuit breaker open -> circuit_breaker_state_changes_total
    cb = CircuitBreaker(
        "test_metric_cb", failure_threshold=1, recovery_timeout_seconds=10.0
    )
    cb.record_failure()

    # 3. JEV fallback -> jev_fallback_total
    cand = CandidateBuilder().build(ExperienceIngestor().ingest("Remember Python"))
    GeminiJEVAdapter(api_key="").evaluate(cand, ())

    # 4. Dream lease reclaim -> dream_lease_reclaims_total
    dq = DreamQueue(tmp_path / "dream.sqlite3")
    dq.enqueue(DreamJob(tenant_id="t1", trigger_event_ids=("m-1",)))
    claimed = dq.claim_next(DreamEngine())
    assert claimed is not None
    old_ts = (datetime.now(UTC) - timedelta(seconds=120)).isoformat()
    with dq._connect() as conn:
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

    # 5. Unfinished erasure -> erasure_jobs_in_progress > 0
    m = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="first fills quota",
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

        # 6. Quota exceeded -> quota_rejections_total
        r_quota = client.post(
            "/v1/memories",
            json={"content": "over quota", "source": "t", "scope": "user"},
        )
        assert r_quota.status_code == 429

        # 7. DB locked -> db_busy_total
        def _locked(*args, **kwargs):
            raise sqlite3.OperationalError("database is locked")

        monkeypatch.setattr(repo, "create", _locked)
        r_busy = client.post(
            "/v1/memories", json={"content": "locked", "source": "t", "scope": "user"}
        )
        assert r_busy.status_code == 503
        monkeypatch.undo()
        monkeypatch.setenv("MEMORY_METRICS_TOKEN", "real-metrics-tok")
        monkeypatch.delenv("MEMORY_API_KEYS", raising=False)

        # Create unfinished erasure
        repo.erase_memory(str(m.memory_id), tenant_id="default")

        # 8. LLM failure -> llm_errors_total
        provider = GeminiChatProvider(api_key="bad-key")
        monkeypatch.setitem(
            __import__("sys").modules,
            "google.genai",
            type(
                "M",
                (),
                {
                    "Client": lambda **kw: type(
                        "C",
                        (),
                        {
                            "models": type(
                                "Models",
                                (),
                                {
                                    "generate_content": lambda *a, **k: (
                                        _ for _ in ()
                                    ).throw(RuntimeError("HTTP 503"))
                                },
                            )()
                        },
                    )(),
                    "types": type("T", (), {"GenerateContentConfig": lambda **kw: kw}),
                },
            ),
        )
        try:
            provider.generate(system_prompt="s", user_prompt="u")
        except Exception:
            pass

        resp = client.get("/metrics", headers={"X-Metrics-Token": "real-metrics-tok"})
        assert resp.status_code == 200
        body = resp.text
        for expected in (
            'retrieval_mode_total{mode="lexical"} 1.0',
            'retrieval_degraded_total{reason="vector_unavailable"} 1.0',
            'circuit_breaker_state_changes_total{breaker="test_metric_cb",state="open"} 1.0',
            'jev_fallback_total{provider="gemini"} 1.0',
            "dream_lease_reclaims_total 1.0",
            'quota_rejections_total{kind="max_memories"} 1.0',
            'db_busy_total{component="sqlite"} 1.0',
            'llm_errors_total{provider="gemini"} 1.0',
            "erasure_jobs_in_progress 1.0",
        ):
            assert expected in body, (
                f"Missing expected real metric line: {expected}\nActual:\n{body}"
            )
    finally:
        app.dependency_overrides.clear()

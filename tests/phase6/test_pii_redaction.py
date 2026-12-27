"""Tests for optional ingestion-time PII redaction hook."""

from __future__ import annotations

from pathlib import Path

import pytest

from memory_engine.api.orchestrator import MemoryOrchestrator
from memory_engine.formation.pii import (
    RegexPIIRedactor,
    configured_pii_redaction_enabled,
)
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_configured_pii_redaction_env_validation(monkeypatch) -> None:
    monkeypatch.delenv("MEMORY_PII_REDACTION_ENABLED", raising=False)
    assert configured_pii_redaction_enabled() is False

    monkeypatch.setenv("MEMORY_PII_REDACTION_ENABLED", "true")
    assert configured_pii_redaction_enabled() is True

    monkeypatch.setenv("MEMORY_PII_REDACTION_ENABLED", "maybe")
    with pytest.raises(ValueError):
        configured_pii_redaction_enabled()


def test_regex_pii_redactor_masks_common_patterns() -> None:
    redactor = RegexPIIRedactor()
    sample = (
        "Email me at alice@example.com or call 415-555-0199. "
        "SSN 123-45-6789 token sk-1234567890abcdef."
    )
    redacted = redactor.redact(sample)
    assert "alice@example.com" not in redacted
    assert "415-555-0199" not in redacted
    assert "123-45-6789" not in redacted
    assert "sk-1234567890abcdef" not in redacted
    assert "[REDACTED_EMAIL]" in redacted
    assert "[REDACTED_PHONE]" in redacted
    assert "[REDACTED_SSN]" in redacted
    assert "[REDACTED_TOKEN]" in redacted


def test_orchestrator_applies_pii_redaction_when_enabled(
    tmp_path: Path, monkeypatch
) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    obj = ObjectStore(tmp_path / "objects")
    ev = EvidenceRegistry(tmp_path / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    orch = MemoryOrchestrator(svc, ev)

    monkeypatch.setenv("MEMORY_PII_REDACTION_ENABLED", "false")
    res_off = orch.process(
        "My backup email is bob@example.com",
        source="chat",
        scope="user",
        tenant_id="t1",
    )
    assert res_off.memory is not None
    assert "bob@example.com" in res_off.memory.content

    monkeypatch.setenv("MEMORY_PII_REDACTION_ENABLED", "true")
    res_on = orch.process(
        "My primary email is carol@example.com",
        source="chat",
        scope="user",
        tenant_id="t1",
    )
    assert res_on.memory is not None
    assert "carol@example.com" not in res_on.memory.content
    assert "[REDACTED_EMAIL]" in res_on.memory.content


def test_pii_redaction_applied_on_create_patch_and_dream_writes(
    tmp_path: Path, monkeypatch
) -> None:
    from fastapi.testclient import TestClient

    from memory_engine.api.app import app
    from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
    from memory_engine.api.middleware import get_rate_limiter

    monkeypatch.setenv("MEMORY_PII_REDACTION_ENABLED", "true")
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    get_rate_limiter().reset()

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    obj = ObjectStore(tmp_path / "objects")
    ev = EvidenceRegistry(tmp_path / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)

    app.dependency_overrides[get_memory_service] = lambda: svc
    app.dependency_overrides[get_evidence_registry] = lambda: ev
    try:
        client = TestClient(app)
        # POST /v1/memories redacts content AND evidence blob (original not retained)
        r_create = client.post(
            "/v1/memories",
            json={
                "content": "Contact dave@example.com ASAP",
                "source": "api",
                "scope": "user",
            },
        )
        assert r_create.status_code == 201
        created = r_create.json()
        assert "dave@example.com" not in created["content"]
        assert "[REDACTED_EMAIL]" in created["content"]

        # Verify evidence blob does not retain original email
        ev_rec = repo.get_evidence(
            ev_id := __import__(
                "memory_engine.kernel.ids", fromlist=["EvidenceId"]
            ).EvidenceId(value=created["evidence_ids"][0])
        )
        raw_blob = obj.get(ev_rec.content_hash, tenant_id="default").decode("utf-8")
        assert "dave@example.com" not in raw_blob
        assert "[REDACTED_EMAIL]" in raw_blob

        # PATCH /v1/memories/{id} redacts updated content
        r_patch = client.patch(
            f"/v1/memories/{created['memory_id']}",
            json={"expected_version": 1, "content": "New SSN is 123-45-6789"},
        )
        assert r_patch.status_code == 200
        assert "123-45-6789" not in r_patch.json()["content"]
        assert "[REDACTED_SSN]" in r_patch.json()["content"]
    finally:
        app.dependency_overrides.clear()


def test_pii_redaction_covers_dream_merge_and_relationship_reason(
    tmp_path: Path, monkeypatch
) -> None:
    from memory_engine.dreaming.models import DreamJob
    from memory_engine.dreaming.orchestrator import DreamOrchestrator
    from memory_engine.dreaming.queue import DreamQueue
    from memory_engine.dreaming.result_store import DreamResultStore
    from memory_engine.kernel.ids import MemoryId
    from memory_engine.kernel.models import Memory, MemoryType

    monkeypatch.setenv("MEMORY_PII_REDACTION_ENABLED", "true")

    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    obj = ObjectStore(tmp_path / "objects")
    ev = EvidenceRegistry(tmp_path / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)

    e1 = ev.register(b"Contact [REDACTED_EMAIL] for project Apollo", source="chat")
    e2 = ev.register(
        b"Please contact [REDACTED_EMAIL] for project Apollo", source="chat"
    )
    m1 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Contact bob@secret.org for project Apollo",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(e1.evidence_id,),
            scope="user",
            confidence=0.9,
        )
    )
    m2 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Please contact bob@secret.org for project Apollo",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(e2.evidence_id,),
            scope="user",
            confidence=0.85,
        )
    )
    assert "bob@secret.org" not in m1.content
    assert "[REDACTED_EMAIL]" in m1.content

    # Dream auto-merge path preserves redacted content and does not leak raw PII.
    queue = DreamQueue(tmp_path / "dream.sqlite3")
    results = DreamResultStore(tmp_path / "dream.sqlite3")
    dream = DreamOrchestrator(
        memory_service=svc,
        queue=queue,
        result_store=results,
        auto_consolidate_duplicates=True,
    )
    queue.enqueue(DreamJob(trigger_event_ids=("auto_consolidate",)))
    dream.run_next()
    primary = svc.get(m1.memory_id)
    assert "bob@secret.org" not in primary.content
    assert "[REDACTED_EMAIL]" in primary.content

    # Dream relationship reason path redacts PII before persisting.
    rel = svc.record_dream_relationship(
        str(m1.memory_id),
        str(m2.memory_id),
        relation_type="shares_entity",
        confidence=0.9,
        reason="Shared email bob@secret.org and phone 415-555-0199",
    )
    assert "bob@secret.org" not in rel["reason"]
    assert "415-555-0199" not in rel["reason"]
    assert "[REDACTED_EMAIL]" in rel["reason"]
    assert "[REDACTED_PHONE]" in rel["reason"]

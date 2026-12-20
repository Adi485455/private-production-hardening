"""Tests for optional ingestion-time PII redaction hook."""

from __future__ import annotations

from pathlib import Path

import pytest

from memory_engine.api.orchestrator import MemoryOrchestrator
from memory_engine.formation.pii import RegexPIIRedactor, configured_pii_redaction_enabled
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


def test_orchestrator_applies_pii_redaction_when_enabled(tmp_path: Path, monkeypatch) -> None:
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

"""Tests for per-tenant retention policies (dry-run and live execution)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_memory_service
from memory_engine.api.keys import ApiKeyStore
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.dreaming.retention import (
    RetentionPolicy,
    configured_retention_policy,
    run_retention_pass,
)
from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryStatus, MemoryType
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_configured_retention_policy_validation(monkeypatch) -> None:
    monkeypatch.setenv("MEMORY_RETENTION_MAX_AGE_DAYS", "-1")
    with pytest.raises(ValueError):
        configured_retention_policy()

    monkeypatch.setenv("MEMORY_RETENTION_MAX_AGE_DAYS", "30")
    monkeypatch.setenv("MEMORY_RETENTION_MIN_IMPORTANCE", "0.4")
    monkeypatch.setenv("MEMORY_RETENTION_EVIDENCE_TTL_DAYS", "90")
    policy = configured_retention_policy()
    assert policy.max_age_days == 30
    assert policy.min_importance == 0.4
    assert policy.evidence_ttl_days == 90


def test_retention_dry_run_and_apply_preserves_history(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "test-pepper-at-least-16-chars")
    monkeypatch.delenv("MEMORY_API_KEYS", raising=False)
    get_rate_limiter().reset()

    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    svc = PersistentMemoryService(repo)
    now = datetime.now(UTC)

    old_mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Very old note",
            memory_type=MemoryType.EPISODIC,
            evidence_ids=(EvidenceId.new(),),
            created_at=now - timedelta(days=45),
            updated_at=now - timedelta(days=45),
            learned_at=now - timedelta(days=45),
            importance=0.8,
            scope="user",
            tenant_id="tenant_a",
        )
    )
    low_mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Low importance chatter",
            memory_type=MemoryType.EPISODIC,
            evidence_ids=(EvidenceId.new(),),
            importance=0.1,
            scope="user",
            tenant_id="tenant_a",
        )
    )
    keep_mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Recent important decision",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            importance=0.9,
            scope="user",
            tenant_id="tenant_a",
        )
    )
    other_mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Tenant B old note",
            memory_type=MemoryType.EPISODIC,
            evidence_ids=(EvidenceId.new(),),
            created_at=now - timedelta(days=100),
            updated_at=now - timedelta(days=100),
            learned_at=now - timedelta(days=100),
            importance=0.1,
            scope="user",
            tenant_id="tenant_b",
        )
    )

    policy = RetentionPolicy(max_age_days=30, min_importance=0.3, evidence_ttl_days=40)

    # Dry-run: identifies candidates, makes zero mutations
    dry = run_retention_pass(svc, policy, tenant_id="tenant_a", dry_run=True, now=now)
    assert dry.dry_run is True
    assert dry.evaluated_count == 3
    assert len(dry.archived_candidates) == 2
    assert len(dry.evidence_expired_candidates) == 1
    assert dry.applied_count == 0
    assert repo.get(old_mem.memory_id).status == MemoryStatus.ACTIVE
    assert repo.get(low_mem.memory_id).status == MemoryStatus.ACTIVE

    # Apply via API endpoint as tenant_admin
    key_store = ApiKeyStore(db_path)
    _, ta_admin = key_store.create_key(
        tenant_id="tenant_a", name="ta-admin", scopes=["tenant_admin"]
    )
    app.dependency_overrides[get_memory_service] = lambda: svc
    try:
        client = TestClient(app)
        # tenant_admin blocked from running retention on tenant_b
        r_forbid = client.post(
            "/v1/admin/retention/run",
            json={"tenant_id": "tenant_b", "dry_run": True, "max_age_days": 30},
            headers={"X-API-Key": ta_admin},
        )
        assert r_forbid.status_code == 403

        r_apply = client.post(
            "/v1/admin/retention/run",
            json={
                "tenant_id": "tenant_a",
                "dry_run": False,
                "max_age_days": 30,
                "min_importance": 0.3,
            },
            headers={"X-API-Key": ta_admin},
        )
        assert r_apply.status_code == 200
        assert r_apply.json()["applied_count"] == 2
    finally:
        app.dependency_overrides.clear()

    # History preserved: old_mem and low_mem are ARCHIVED (not deleted)
    assert repo.get(old_mem.memory_id).status == MemoryStatus.ARCHIVED
    assert repo.get(low_mem.memory_id).status == MemoryStatus.ARCHIVED
    assert repo.get(keep_mem.memory_id).status == MemoryStatus.ACTIVE
    assert repo.get(other_mem.memory_id).status == MemoryStatus.ACTIVE


def test_retention_hard_delete_uses_erasure_path_and_retrieval_handles_missing_evidence(
    tmp_path: Path,
) -> None:
    from memory_engine.retrieval import RetrievalEngine
    from memory_engine.storage.evidence_registry import EvidenceRegistry
    from memory_engine.storage.object_store import ObjectStore

    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    obj = ObjectStore(tmp_path / "objects")
    ev_reg = EvidenceRegistry(tmp_path / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    now = datetime.now(UTC)

    # Create an already-archived memory older than hard_delete_after_days
    old_archived = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Expired archived record",
            memory_type=MemoryType.EPISODIC,
            evidence_ids=(EvidenceId.new(),),
            created_at=now - timedelta(days=120),
            updated_at=now - timedelta(days=100),
            learned_at=now - timedelta(days=120),
            status=MemoryStatus.ARCHIVED,
            scope="user",
            tenant_id="tenant_r",
        )
    )
    # Create active memory pointing to missing evidence ID
    missing_ev_mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="Active memory about python testing",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="tenant_r",
        )
    )

    policy = RetentionPolicy(hard_delete_after_days=90)
    report = run_retention_pass(
        svc, policy, tenant_id="tenant_r", dry_run=False, now=now, object_store=obj
    )
    assert report.hard_deleted_count == 1
    assert repo.list_memories(tenant_id="tenant_r") == (missing_ev_mem,)
    tombstones = repo.list_erasure_tombstones(tenant_id="tenant_r")
    assert len(tombstones) == 1
    assert tombstones[0]["reason"] == "retention"
    assert tombstones[0]["target_id"] == str(old_archived.memory_id)

    # Retrieval must handle missing evidence gracefully (no crash)
    engine = RetrievalEngine(memory_service=svc, evidence_registry=ev_reg)
    retrieved = engine.retrieve("python testing", scope="user", tenant_id="tenant_r")
    assert len(retrieved.items) == 1
    assert retrieved.items[0].memory.memory_id == missing_ev_mem.memory_id

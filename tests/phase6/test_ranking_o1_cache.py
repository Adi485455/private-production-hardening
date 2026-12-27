"""Tests for O(1) bounded scope content-length cache in PersistentMemoryService."""

from __future__ import annotations

from pathlib import Path

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_scope_len_cache_stays_o1_and_invalidates_on_create_and_erase(
    tmp_path: Path, monkeypatch
) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)

    calls = 0
    real_agg = repo.sum_active_content_length

    def _counting_agg(*, tenant_id: str, scope: str) -> int:
        nonlocal calls
        calls += 1
        return real_agg(tenant_id=tenant_id, scope=scope)

    monkeypatch.setattr(repo, "sum_active_content_length", _counting_agg)

    def _add(txt: str) -> Memory:
        ev = ev_reg.prepare(txt.encode(), source="test", tenant_id="t1")
        return svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=txt,
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev.evidence_id,),
                scope="user",
                tenant_id="t1",
            ),
            evidence=ev,
        )

    m1 = _add("alpha")
    assert svc.sum_active_content_length(tenant_id="t1", scope="user") == 5
    assert svc.sum_active_content_length(tenant_id="t1", scope="user") == 5
    assert calls == 1  # second call served O(1) from cache

    # Create invalidates cache
    _add("beta")
    assert svc.sum_active_content_length(tenant_id="t1", scope="user") == 9
    assert calls == 2

    # Tenant erasure invalidates cache
    svc.erase_tenant("t1")
    assert svc.sum_active_content_length(tenant_id="t1", scope="user") == 0
    assert calls == 3
    _ = m1

"""Deterministic tests for backup_cli handling temp files and vanishing referenced objects."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from memory_engine.api.backup_cli import create_online_backup
from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_backup_skips_object_store_temp_files(tmp_path: Path) -> None:
    data_dir = tmp_path / "live"
    backup_dir = tmp_path / "backup"
    repo = SQLiteMemoryRepository(data_dir / "memories.sqlite3")
    obj = ObjectStore(data_dir / "objects")
    ev_reg = EvidenceRegistry(data_dir / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    ev = ev_reg.prepare(b"real object content", source="test", tenant_id="t1")
    svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="real object content",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )
    # Plant ObjectStore atomic temp files alongside real objects
    temp_file = data_dir / "objects" / "t1" / ".object-abc123.tmp"
    temp_file.parent.mkdir(parents=True, exist_ok=True)
    temp_file.write_bytes(b"in-flight write")

    manifest = create_online_backup(data_dir, backup_dir)
    assert manifest["object_count"] == 1
    assert not any(
        p.name.startswith(".object-") for p in (backup_dir / "objects").rglob("*")
    )


def test_backup_fails_loudly_if_referenced_object_vanishes_mid_copy(
    tmp_path: Path, monkeypatch
) -> None:
    data_dir = tmp_path / "live"
    backup_dir = tmp_path / "backup"
    repo = SQLiteMemoryRepository(data_dir / "memories.sqlite3")
    obj = ObjectStore(data_dir / "objects")
    ev_reg = EvidenceRegistry(data_dir / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    ev = ev_reg.prepare(b"referenced content", source="test", tenant_id="t1")
    svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="referenced content",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )
    real_copy2 = shutil.copy2

    def _vanishing_copy2(src, dst, *args, **kwargs):
        p = Path(src)
        if f"{p.parent.name}{p.name}" == ev.content_hash or p.name == ev.content_hash:
            raise FileNotFoundError(str(src))
        return real_copy2(src, dst, *args, **kwargs)

    monkeypatch.setattr(shutil, "copy2", _vanishing_copy2)
    with pytest.raises(RuntimeError, match="Referenced evidence object vanished"):
        create_online_backup(data_dir, backup_dir)


def test_backup_fails_if_referenced_object_missing_before_copy(tmp_path: Path) -> None:
    data_dir = tmp_path / "live"
    backup_dir = tmp_path / "backup"
    repo = SQLiteMemoryRepository(data_dir / "memories.sqlite3")
    obj = ObjectStore(data_dir / "objects")
    ev_reg = EvidenceRegistry(data_dir / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    ev = ev_reg.prepare(b"already erased object", source="test", tenant_id="t1")
    svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="already erased object",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )
    # Remove the backing object before backup copy starts (simulates erase before copy reached it)
    obj.delete_object(ev.content_hash, tenant_id="t1")
    with pytest.raises(RuntimeError, match="Backup incomplete: 1 evidence object"):
        create_online_backup(data_dir, backup_dir)


def test_backup_succeeds_after_single_memory_and_tenant_erasure(tmp_path: Path) -> None:
    data_dir = tmp_path / "live"
    backup_dir = tmp_path / "backup"
    repo = SQLiteMemoryRepository(data_dir / "memories.sqlite3")
    obj = ObjectStore(data_dir / "objects")
    ev_reg = EvidenceRegistry(data_dir / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)

    # Identical bytes across tenant t1 and t2 (per-tenant object prefixes)
    ev_t1_a = ev_reg.prepare(b"shared bytes", source="test", tenant_id="t1")
    m_t1_a = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="t1 memory A",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev_t1_a.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev_t1_a,
    )
    ev_t1_b = ev_reg.prepare(b"t1 unique bytes", source="test", tenant_id="t1")
    svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="t1 memory B",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev_t1_b.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev_t1_b,
    )
    ev_t2 = ev_reg.prepare(b"shared bytes", source="test", tenant_id="t2")
    svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="t2 memory",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev_t2.evidence_id,),
            scope="user",
            tenant_id="t2",
        ),
        evidence=ev_t2,
    )

    # 1. Single-memory erasure followed by online backup
    svc.erase_memory(m_t1_a.memory_id, tenant_id="t1", object_store=obj)
    m1 = create_online_backup(data_dir, backup_dir)
    assert m1["object_count"] == 2

    # 2. Full tenant erasure followed by online backup (t2's copy must remain intact)
    svc.erase_tenant("t1", object_store=obj)
    m2 = create_online_backup(data_dir, backup_dir)
    assert m2["object_count"] == 1

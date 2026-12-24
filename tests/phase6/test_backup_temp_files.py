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
    assert not any(p.name.startswith(".object-") for p in (backup_dir / "objects").rglob("*"))


def test_backup_fails_loudly_if_referenced_object_vanishes_mid_copy(tmp_path: Path, monkeypatch) -> None:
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

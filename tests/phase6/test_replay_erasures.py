"""Tests for PRAGMA secure_delete, WAL truncate, and replay-erasures on restored backups."""

from __future__ import annotations

import json
import shutil
import sqlite3
from pathlib import Path

from memory_engine.api.erasure_cli import replay_erasures_from_file
from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_secure_delete_enabled_and_replay_erasures_on_restored_backup(
    tmp_path: Path,
) -> None:
    live_dir = tmp_path / "live"
    backup_dir = tmp_path / "backup"
    live_db = live_dir / "memories.sqlite3"
    live_obj_dir = live_dir / "objects"

    repo = SQLiteMemoryRepository(live_db)
    # Verify PRAGMA secure_delete is enabled
    with repo._connect() as conn:
        assert conn.execute("PRAGMA secure_delete").fetchone()[0] == 1

    obj = ObjectStore(live_obj_dir)
    ev_reg = EvidenceRegistry(live_dir / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)

    ev = ev_reg.prepare(b"BACKUP_SECRET_DATA", source="chat", tenant_id="tenant_old")
    svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="BACKUP_SECRET_DATA",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="tenant_old",
        ),
        evidence=ev,
    )

    # Take backup BEFORE erasure
    shutil.copytree(live_dir, backup_dir)

    # Erase tenant on live DB and export tombstones
    svc.erase_tenant(
        "tenant_old", actor_key_id="plat", actor_tenant_id="ops", object_store=obj
    )
    tombstones = list(repo.list_erasure_tombstones())
    ts_file = tmp_path / "tombstones.json"
    ts_file.write_text(json.dumps(tombstones), encoding="utf-8")

    # Confirm backup still has the pre-erasure data
    backup_db = backup_dir / "memories.sqlite3"
    backup_obj = backup_dir / "objects"
    bconn = sqlite3.connect(backup_db)
    assert (
        bconn.execute(
            "SELECT COUNT(*) FROM memories WHERE tenant_id = 'tenant_old'"
        ).fetchone()[0]
        == 1
    )
    bconn.close()

    # Replay tombstones onto restored backup
    replayed = replay_erasures_from_file(
        db_path=backup_db, tombstones_file=ts_file, objects_dir=backup_obj
    )
    assert replayed == 1

    bconn = sqlite3.connect(backup_db)
    assert (
        bconn.execute(
            "SELECT COUNT(*) FROM memories WHERE tenant_id = 'tenant_old'"
        ).fetchone()[0]
        == 0
    )
    assert (
        bconn.execute(
            "SELECT COUNT(*) FROM domain_events WHERE tenant_id = 'tenant_old'"
        ).fetchone()[0]
        == 0
    )
    bconn.close()
    assert not (backup_obj / "tenant_old").exists()

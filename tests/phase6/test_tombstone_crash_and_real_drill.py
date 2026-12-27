"""Tests for fsync tombstone-before-erase crash safety and the full restore drill."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from memory_engine.api.erasure_cli import replay_erasures_from_file
from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository
from memory_engine.storage.tombstone_log import TombstoneLog


def test_crash_between_tombstone_fsync_and_db_erase_is_recoverable(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    obj = ObjectStore(tmp_path / "objects")
    ev_reg = EvidenceRegistry(tmp_path / "evidence", obj, sqlite_repository=repo)
    svc = PersistentMemoryService(repo)
    ev = ev_reg.prepare(b"CRASH_TEST_SECRET", source="test", tenant_id="t1")
    mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="CRASH_TEST_SECRET",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        ),
        evidence=ev,
    )

    script = f"""
import os
from memory_engine.kernel.ids import MemoryId
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository

repo = SQLiteMemoryRepository({str(db_path)!r})
svc = PersistentMemoryService(repo)
repo.erase_memory = lambda *a, **kw: os._exit(99)
svc.erase_memory(MemoryId(value={str(mem.memory_id)!r}), tenant_id="t1")
"""
    proc = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True
    )
    assert proc.returncode == 99, (
        f"Expected hard exit 99, got {proc.returncode}: {proc.stderr}"
    )

    # Tombstone MUST already be fsynced on disk with a valid hash chain
    log_path = tmp_path / "tombstones.jsonl"
    assert log_path.exists()
    tl = TombstoneLog(log_path)
    assert tl.verify_chain() is True
    entries = tl.read_all()
    assert len(entries) == 1
    assert entries[0]["target_id"] == str(mem.memory_id)

    import pytest

    # Replaying that log onto SQLite removes the memory cleanly
    replayed = replay_erasures_from_file(
        db_path=db_path, tombstones_file=log_path, objects_dir=tmp_path / "objects"
    )
    assert replayed == 1
    with pytest.raises(KeyError):
        repo.get(mem.memory_id)


def test_full_restore_drill_runs_end_to_end(tmp_path: Path) -> None:
    root = Path(__file__).resolve().parents[2]
    proc = subprocess.run(
        [sys.executable, str(root / "scripts" / "restore_drill.py")],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, (
        f"restore_drill failed:\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}"
    )
    payload = json.loads(proc.stdout)
    assert payload["status"] == "ok"
    assert payload["seeded_memories"] >= 1000
    assert payload["remaining_memories"] == (
        payload["seeded_memories"]
        + payload["concurrent_writes_in_backup"]
        - payload["erased_memories"]
    )
    assert payload["encrypted_backup_verified"] is True
    assert payload["tombstone_chain_verified"] is True
    assert payload["revoked_key_stays_revoked"] is True
    assert payload["erased_absent_everywhere"] is True

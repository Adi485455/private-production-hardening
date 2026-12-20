"""Automated backup & restore drill verifying integrity, checksums, and erasure replay."""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

from memory_engine.api.backup_cli import create_online_backup
from memory_engine.api.erasure_cli import replay_erasures_from_file
from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def run_restore_drill(work_dir: Path | None = None) -> dict[str, object]:
    """Run an end-to-end backup, erasure, restore, replay-erasures, and integrity drill."""
    tmp_ctx = tempfile.TemporaryDirectory() if work_dir is None else None
    base = Path(tmp_ctx.name) if tmp_ctx is not None else work_dir
    try:
        live_dir = base / "live"
        backup_dir = base / "backup"
        restore_dir = base / "restore"

        repo = SQLiteMemoryRepository(live_dir / "memories.sqlite3")
        obj = ObjectStore(live_dir / "objects")
        ev_reg = EvidenceRegistry(live_dir / "evidence", obj, sqlite_repository=repo)
        svc = PersistentMemoryService(repo)

        ev_keep = ev_reg.prepare(b"keep this memory", source="drill", tenant_id="tenant_keep")
        keep_mem = svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content="keep this memory",
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev_keep.evidence_id,),
                scope="user",
                tenant_id="tenant_keep",
            ),
            evidence=ev_keep,
        )
        ev_erase = ev_reg.prepare(b"DRILL_ERASED_SECRET_001", source="drill", tenant_id="tenant_erase")
        erase_mem = svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content="DRILL_ERASED_SECRET_001",
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev_erase.evidence_id,),
                scope="user",
                tenant_id="tenant_erase",
            ),
            evidence=ev_erase,
        )

        # 1. Take online backup BEFORE erasure
        manifest = create_online_backup(live_dir, backup_dir)
        assert "memories.sqlite3" in manifest["databases"]

        # 2. Erase tenant_erase on live DB and export tombstones
        svc.erase_tenant("tenant_erase", actor_key_id="drill", actor_tenant_id="ops", object_store=obj)
        tombstones_path = base / "tombstones.json"
        tombstones_path.write_text(json.dumps(list(repo.list_erasure_tombstones())), encoding="utf-8")

        # 3. Restore backup into fresh directory and verify SHA-256 checksum
        shutil.copytree(backup_dir, restore_dir)
        restored_db = restore_dir / "memories.sqlite3"
        actual_sha = hashlib.sha256(restored_db.read_bytes()).hexdigest()
        assert actual_sha == manifest["databases"]["memories.sqlite3"], "Backup checksum mismatch"

        # 4. Run PRAGMA integrity_check
        conn = sqlite3.connect(restored_db)
        try:
            integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
            assert integrity == "ok", f"integrity_check failed: {integrity}"
        finally:
            conn.close()

        # 5. Replay erasures onto restored DB and object store
        replayed = replay_erasures_from_file(
            db_path=restored_db,
            tombstones_file=tombstones_path,
            objects_dir=restore_dir / "objects",
        )
        assert replayed >= 1

        # 6. Verify erased memory NEVER reappears and kept memory is intact
        restored_repo = SQLiteMemoryRepository(restored_db)
        remaining_ids = {str(m.memory_id) for m in restored_repo.list_memories()}
        if str(erase_mem.memory_id) in remaining_ids:
            raise AssertionError("ERASED MEMORY REAPPEARED AFTER RESTORE!")
        assert str(keep_mem.memory_id) in remaining_ids
        assert not (restore_dir / "objects" / "tenant_erase").exists()

        return {
            "status": "ok",
            "checksum_verified": True,
            "integrity_check": "ok",
            "replayed_tombstones": replayed,
            "remaining_memories": len(remaining_ids),
        }
    finally:
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


if __name__ == "__main__":
    result = run_restore_drill()
    print(json.dumps(result, indent=2))
    sys.exit(0)

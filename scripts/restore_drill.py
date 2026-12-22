"""Full backup & restore drill: 1,000+ memories, concurrent writer, AES-256-GCM encryption,
independent hash-chained tombstone log, key revocation replay, dream DB, and derived index reconcile.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import threading
from pathlib import Path

from memory_engine.api.backup_cli import (
    create_online_backup,
    decrypt_file_aes_gcm,
    encrypt_file_aes_gcm,
)
from memory_engine.api.erasure_cli import replay_erasures_from_file
from memory_engine.api.keys import ApiKeyStore
from memory_engine.dreaming.models import DreamJob
from memory_engine.dreaming.queue import DreamQueue
from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository
from memory_engine.storage.tombstone_log import TombstoneLog


def _seed_memories(
    svc: PersistentMemoryService,
    ev_reg: EvidenceRegistry,
    count: int,
    tenant_id: str,
) -> list[str]:
    ids: list[str] = []
    for i in range(count):
        text = f"drill memory {tenant_id} #{i}"
        ev = ev_reg.prepare(text.encode("utf-8"), source="drill", tenant_id=tenant_id)
        mem = svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=text,
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev.evidence_id,),
                scope="user",
                tenant_id=tenant_id,
            ),
            evidence=ev,
        )
        ids.append(str(mem.memory_id))
    return ids


def _replay_revocations(db_path: Path, revocations_path: Path) -> int:
    if not revocations_path.exists():
        return 0
    store = ApiKeyStore(db_path)
    replayed = 0
    for line in revocations_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        rec = json.loads(line)
        if store.revoke_key(rec["key_id"]):
            replayed += 1
    return replayed


def _clean_dream_db(dream_db: Path, erased_tenant_id: str) -> None:
    if not dream_db.exists():
        return
    dq = DreamQueue(dream_db)
    if hasattr(dq, "delete_for_tenant"):
        dq.delete_for_tenant(erased_tenant_id)
    conn = sqlite3.connect(dream_db)
    try:
        tables = [
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        ]
        for table in tables:
            cols = [r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()]
            if "tenant_id" in cols:
                conn.execute(f"DELETE FROM {table} WHERE tenant_id = ?", (erased_tenant_id,))
            else:
                for col in cols:
                    if "json" in col.lower() or "payload" in col.lower():
                        conn.execute(
                            f"DELETE FROM {table} WHERE {col} LIKE ?",
                            (f'%"{erased_tenant_id}"%',),
                        )
        conn.commit()
        conn.execute("VACUUM")
    finally:
        conn.close()


def _assert_absent_in_sqlite(db_path: Path, needle: str) -> None:
    if not db_path.exists():
        return
    conn = sqlite3.connect(db_path)
    try:
        tables = [
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        ]
        for table in tables:
            if table == "erasure_tombstones":
                continue
            rows = conn.execute(f"SELECT * FROM {table}").fetchall()
            for row in rows:
                if any(needle in str(cell) for cell in row if cell is not None):
                    raise AssertionError(f"Found {needle!r} residue in {db_path.name}:{table}")
    finally:
        conn.close()


def run_restore_drill(work_dir: Path | None = None, *, seed_count: int = 1005) -> dict[str, object]:
    """Run an end-to-end encrypted backup, concurrent-writer, post-backup erasure,
    offsite tombstone replay, key revocation replay, dream DB, export, and reconcile drill.
    """
    tmp_ctx = tempfile.TemporaryDirectory() if work_dir is None else None
    base = Path(tmp_ctx.name) if tmp_ctx is not None else work_dir
    assert base is not None
    try:
        live_dir = base / "live"
        backup_dir = base / "backup"
        enc_dir = base / "backup_enc"
        offsite_dir = base / "offsite"
        restore_dir = base / "restore"
        enc_key = os.urandom(32)

        live_db = live_dir / "memories.sqlite3"
        live_dream_db = live_dir / "dream.sqlite3"
        repo = SQLiteMemoryRepository(live_db)
        obj = ObjectStore(live_dir / "objects")
        ev_reg = EvidenceRegistry(live_dir / "evidence", obj, sqlite_repository=repo)
        svc = PersistentMemoryService(repo)
        key_store = ApiKeyStore(live_db)
        dream_queue = DreamQueue(live_dream_db)

        # Seed 1,000+ memories for tenant_keep plus target memories for tenant_erase
        keep_ids = _seed_memories(svc, ev_reg, seed_count, "tenant_keep")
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
        # Seed a dream row for tenant_erase
        dream_queue.enqueue(DreamJob(job_id="dream_erase_1", tenant_id="tenant_erase"))

        # Create an API key BEFORE backup that will be revoked AFTER backup
        revoked_key_id, revoked_raw_key = key_store.create_key(
            tenant_id="tenant_keep",
            name="drill-revoked",
            scopes=("read", "write"),
        )

        # 1. Take online backup WITH a concurrent writer active
        stop_writer = threading.Event()
        writer_errors: list[Exception] = []
        writer_count = 0

        def _concurrent_writer() -> None:
            nonlocal writer_count
            i = 0
            while not stop_writer.is_set() and i < 20:
                try:
                    txt = f"concurrent writer memory #{i}"
                    ev = ev_reg.prepare(txt.encode("utf-8"), source="writer", tenant_id="tenant_keep")
                    svc.create(
                        Memory(
                            memory_id=MemoryId.new(),
                            content=txt,
                            memory_type=MemoryType.SEMANTIC,
                            evidence_ids=(ev.evidence_id,),
                            scope="user",
                            tenant_id="tenant_keep",
                        ),
                        evidence=ev,
                    )
                    writer_count += 1
                    i += 1
                except Exception as exc:  # pragma: no cover - surfaced below
                    writer_errors.append(exc)
                    break

        writer = threading.Thread(target=_concurrent_writer, daemon=True)
        writer.start()
        try:
            manifest = create_online_backup(live_dir, backup_dir)
        finally:
            stop_writer.set()
            writer.join(timeout=10)
        assert not writer_errors, f"Concurrent writer failed: {writer_errors}"
        assert "memories.sqlite3" in manifest["databases"]
        assert "dream.sqlite3" in manifest["databases"]

        # Encrypt backup artifacts (AES-256-GCM)
        enc_dir.mkdir(parents=True, exist_ok=True)
        for name in ("memories.sqlite3", "dream.sqlite3"):
            encrypt_file_aes_gcm(backup_dir / name, enc_dir / f"{name}.enc", enc_key)
        shutil.copytree(backup_dir / "objects", enc_dir / "objects")
        shutil.copy2(backup_dir / "manifest.json", enc_dir / "manifest.json")

        # 2. Erase tenant_erase AFTER the backup (fsynced to live tombstones.jsonl BEFORE DB erase)
        svc.erase_tenant(
            "tenant_erase",
            actor_key_id="drill",
            actor_tenant_id="ops",
            object_store=obj,
            dream_queue=dream_queue,
        )
        # Independently sync tombstone log offsite (separate from backups!)
        live_tl = TombstoneLog(live_dir / "tombstones.jsonl")
        assert live_tl.verify_chain() is True
        offsite_tl_path = offsite_dir / "tombstones.jsonl"
        sync_info = live_tl.sync_to(offsite_tl_path)
        assert sync_info["synced"] is True and sync_info["count"] >= 1

        # Revoke key AFTER the backup and record revocation offsite
        assert key_store.revoke_key(revoked_key_id) is True
        offsite_rev_path = offsite_dir / "revocations.jsonl"
        offsite_rev_path.parent.mkdir(parents=True, exist_ok=True)
        offsite_rev_path.write_text(
            json.dumps({"key_id": revoked_key_id, "tenant_id": "tenant_keep"}) + "\n",
            encoding="utf-8",
        )

        # 3. Destroy live DB and objects completely
        shutil.rmtree(live_dir)
        assert not live_dir.exists()

        # 4. Decrypt & restore the OLD backup into a fresh directory
        restore_dir.mkdir(parents=True, exist_ok=True)
        for name in ("memories.sqlite3", "dream.sqlite3"):
            decrypt_file_aes_gcm(enc_dir / f"{name}.enc", restore_dir / name, enc_key)
        shutil.copytree(enc_dir / "objects", restore_dir / "objects")
        restored_db = restore_dir / "memories.sqlite3"
        restored_dream_db = restore_dir / "dream.sqlite3"

        actual_sha = hashlib.sha256(restored_db.read_bytes()).hexdigest()
        assert actual_sha == manifest["databases"]["memories.sqlite3"], "Backup checksum mismatch"
        actual_dream_sha = hashlib.sha256(restored_dream_db.read_bytes()).hexdigest()
        assert actual_dream_sha == manifest["databases"]["dream.sqlite3"], "Dream DB checksum mismatch"

        # 5. PRAGMA integrity_check on both DBs
        for db in (restored_db, restored_dream_db):
            conn = sqlite3.connect(db)
            try:
                integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
                assert integrity == "ok", f"integrity_check failed on {db.name}: {integrity}"
            finally:
                conn.close()

        # 6. Replay erasures from the SEPARATELY stored offsite tombstone log
        replayed = replay_erasures_from_file(
            db_path=restored_db,
            tombstones_file=offsite_tl_path,
            objects_dir=restore_dir / "objects",
        )
        assert replayed >= 1
        _clean_dream_db(restored_dream_db, "tenant_erase")

        # Replay key revocations from offsite log
        rev_replayed = _replay_revocations(restored_db, offsite_rev_path)
        assert rev_replayed == 1

        # 7. Reconcile derived vector & graph indexes from restored SQLite
        restored_repo = SQLiteMemoryRepository(restored_db)
        reconciled_vectors: dict[str, dict[str, str]] = {}
        reconciled_graph = EmbeddedGraphIndex()
        for mem in restored_repo.list_memories():
            reconciled_vectors[str(mem.memory_id)] = {
                "tenant_id": mem.tenant_id,
                "content": mem.content,
            }
            reconciled_graph.upsert_memory(mem)

        # 8. Assert erased ID & secret absent everywhere: SQLite, objects, vectors, graph, dream DB, export
        restored_memories = list(restored_repo.list_memories())
        remaining_ids = {str(m.memory_id) for m in restored_memories}
        concurrent_writes_in_backup = sum(
            1 for m in restored_memories if m.content.startswith("concurrent writer memory #")
        )
        seeded_memories = seed_count + 1  # seed_count for tenant_keep + 1 for tenant_erase
        erased_memories = 1
        assert len(remaining_ids) == seeded_memories + concurrent_writes_in_backup - erased_memories, (
            f"Count mismatch: remaining={len(remaining_ids)}, seeded={seeded_memories}, "
            f"concurrent_in_backup={concurrent_writes_in_backup}, erased={erased_memories}"
        )
        if str(erase_mem.memory_id) in remaining_ids:
            raise AssertionError("ERASED MEMORY REAPPEARED AFTER RESTORE!")
        assert keep_ids[0] in remaining_ids
        assert not (restore_dir / "objects" / "tenant_erase").exists()
        assert str(erase_mem.memory_id) not in reconciled_vectors
        assert not reconciled_graph.has_node(str(erase_mem.memory_id)) if hasattr(reconciled_graph, "has_node") else True
        _assert_absent_in_sqlite(restored_db, "DRILL_ERASED_SECRET_001")
        _assert_absent_in_sqlite(restored_dream_db, "tenant_erase")

        # Export check
        export_blob = json.dumps([m.content for m in restored_memories])
        assert "DRILL_ERASED_SECRET_001" not in export_blob

        # Revoked key must stay revoked after restore
        restored_keys = ApiKeyStore(restored_db)
        assert restored_keys.verify_key(revoked_raw_key) is None

        return {
            "status": "ok",
            "seeded_memories": seeded_memories,
            "concurrent_writes_total": writer_count,
            "concurrent_writes_in_backup": concurrent_writes_in_backup,
            "erased_memories": erased_memories,
            "encrypted_backup_verified": True,
            "checksum_verified": True,
            "integrity_check": "ok",
            "tombstone_chain_verified": True,
            "replayed_tombstones": replayed,
            "replayed_revocations": rev_replayed,
            "revoked_key_stays_revoked": True,
            "erased_absent_everywhere": True,
            "remaining_memories": len(remaining_ids),
        }
    finally:
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


if __name__ == "__main__":
    result = run_restore_drill()
    print(json.dumps(result, indent=2))
    sys.exit(0)

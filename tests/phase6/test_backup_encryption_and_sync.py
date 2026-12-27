"""Tests for TombstoneLog sync, AES-256-GCM backup encryption, and 1,000-memory concurrent backup drill."""

from __future__ import annotations

import os
import shutil
import sqlite3
import threading
from pathlib import Path

import pytest
from cryptography.exceptions import InvalidTag

from memory_engine.api.backup_cli import (
    create_online_backup,
    decrypt_file_aes_gcm,
    encrypt_file_aes_gcm,
)
from memory_engine.api.keys import ApiKeyStore
from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository
from memory_engine.storage.tombstone_log import TombstoneLog


def test_tombstone_sync_and_aes_gcm_backup_encryption(tmp_path: Path) -> None:
    src_log = tmp_path / "live" / "tombstones.jsonl"
    dst_log = tmp_path / "offsite" / "tombstones.jsonl"
    tl = TombstoneLog(src_log)
    tl.append(
        tombstone_id="ts_1", scope_type="memory", target_id="m1", target_tenant_id="t1"
    )
    res = tl.sync_to(dst_log)
    assert res["synced"] is True
    assert res["count"] == 1
    assert TombstoneLog(dst_log).verify_chain() is True

    # AES-256-GCM encrypt/decrypt round-trip + wrong-key rejection
    raw_file = tmp_path / "sample.sqlite3"
    enc_file = tmp_path / "sample.sqlite3.enc"
    dec_file = tmp_path / "sample.sqlite3.dec"
    raw_file.write_bytes(b"SQLite backup test payload 123456")

    key = os.urandom(32)
    encrypt_file_aes_gcm(raw_file, enc_file, key)
    assert enc_file.read_bytes() != raw_file.read_bytes()
    decrypt_file_aes_gcm(enc_file, dec_file, key)
    assert dec_file.read_bytes() == raw_file.read_bytes()

    with pytest.raises(InvalidTag):
        decrypt_file_aes_gcm(enc_file, tmp_path / "bad.dec", os.urandom(32))


def test_online_backup_with_1000_memories_and_concurrent_writer(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "drill-pepper-1234567890")
    live_dir = tmp_path / "live"
    backup_dir = tmp_path / "backup"
    db_path = live_dir / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    svc = PersistentMemoryService(repo)
    key_store = ApiKeyStore(db_path)
    kid, _ = key_store.create_key(tenant_id="t1", name="k1")

    ev_id = EvidenceId.new()
    for i in range(1000):
        svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=f"seeded fact number {i}",
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev_id,),
                scope="user",
                tenant_id="t1",
            )
        )

    # Concurrent writer running during online SQLite backup
    errors: list[Exception] = []

    def _writer() -> None:
        try:
            for i in range(25):
                svc.create(
                    Memory(
                        memory_id=MemoryId.new(),
                        content=f"concurrent write {i}",
                        memory_type=MemoryType.SEMANTIC,
                        evidence_ids=(ev_id,),
                        scope="user",
                        tenant_id="t1",
                    )
                )
        except Exception as exc:
            errors.append(exc)

    t = threading.Thread(target=_writer)
    t.start()
    manifest = create_online_backup(live_dir, backup_dir)
    t.join(timeout=10)
    key_store.close()
    assert not errors

    # Verify restored backup integrity and >= 1000 memories
    restored = tmp_path / "restored.sqlite3"
    shutil.copy2(backup_dir / "memories.sqlite3", restored)
    conn = sqlite3.connect(restored)
    try:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        count = conn.execute("SELECT COUNT(*) FROM memories").fetchone()[0]
        assert count >= 1000
    finally:
        conn.close()
    assert "memories.sqlite3" in manifest["databases"]

"""Online SQLite backup (sqlite3 backup API) + ObjectStore sync + manifest checksums."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sqlite3
from datetime import datetime, timezone
from pathlib import Path


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def create_online_backup(data_dir: Path, backup_dir: Path) -> dict[str, object]:
    """Perform a consistent online SQLite backup and copy ObjectStore blobs."""
    backup_dir.mkdir(parents=True, exist_ok=True)
    checksums: dict[str, str] = {}

    for db_name in ("memories.sqlite3", "dream.sqlite3"):
        src_db = data_dir / db_name
        if not src_db.exists():
            continue
        dst_db = backup_dir / db_name
        src_conn = sqlite3.connect(f"file:{src_db}?mode=ro", uri=True)
        dst_conn = sqlite3.connect(dst_db)
        try:
            src_conn.backup(dst_conn)
        finally:
            dst_conn.close()
            src_conn.close()
        checksums[db_name] = _sha256_file(dst_db)

    src_objects = data_dir / "objects"
    dst_objects = backup_dir / "objects"
    object_count = 0
    if src_objects.exists():
        if dst_objects.exists():
            shutil.rmtree(dst_objects)
        shutil.copytree(src_objects, dst_objects)
        object_count = sum(1 for p in dst_objects.rglob("*") if p.is_file())

    tombstone_log_path = data_dir / "tombstones.jsonl"
    tombstone_pos = {"count": 0, "head_hash": "0" * 64}
    if tombstone_log_path.exists():
        from memory_engine.storage.tombstone_log import TombstoneLog

        tl = TombstoneLog(tombstone_log_path)
        tombstone_pos = tl.current_position()
        shutil.copy2(tombstone_log_path, backup_dir / "tombstones.jsonl")

    manifest = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "databases": checksums,
        "object_count": object_count,
        "tombstone_log": tombstone_pos,
    }
    (backup_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    return manifest


def encrypt_file_aes_gcm(src_path: Path, dst_path: Path, key: bytes) -> None:
    """Encrypt a backup file using AES-256-GCM (12-byte random nonce prefix)."""
    import os
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    if len(key) != 32:
        raise ValueError("AES-256-GCM backup key must be exactly 32 bytes")
    nonce = os.urandom(12)
    ciphertext = AESGCM(key).encrypt(nonce, src_path.read_bytes(), None)
    dst_path.write_bytes(nonce + ciphertext)


def decrypt_file_aes_gcm(src_path: Path, dst_path: Path, key: bytes) -> None:
    """Decrypt an AES-256-GCM backup file written by encrypt_file_aes_gcm."""
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

    if len(key) != 32:
        raise ValueError("AES-256-GCM backup key must be exactly 32 bytes")
    blob = src_path.read_bytes()
    nonce, ciphertext = blob[:12], blob[12:]
    plaintext = AESGCM(key).decrypt(nonce, ciphertext, None)
    dst_path.write_bytes(plaintext)


def main() -> None:
    parser = argparse.ArgumentParser(description="Online backup for Cognitive Memory Engine")
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--backup-dir", type=Path, required=True)
    args = parser.parse_args()
    manifest = create_online_backup(args.data_dir, args.backup_dir)
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()

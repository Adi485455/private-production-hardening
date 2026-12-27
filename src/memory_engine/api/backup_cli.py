"""Online SQLite backup (sqlite3 backup API) + ObjectStore sync + manifest checksums."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sqlite3
from datetime import UTC, datetime
from pathlib import Path


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _is_temp_object_name(name: str) -> bool:
    return name.startswith(".object-") or name.endswith(".tmp")


def _referenced_content_hashes(backed_up_db: Path) -> set[str]:
    if not backed_up_db.exists():
        return set()
    conn = sqlite3.connect(f"file:{backed_up_db}?mode=ro", uri=True)
    try:
        rows = conn.execute(
            "SELECT DISTINCT content_hash FROM evidence_records"
        ).fetchall()
        return {str(r[0]) for r in rows if r[0]}
    except sqlite3.OperationalError:
        return set()
    finally:
        conn.close()


def _copy_objects_safe(src_objects: Path, dst_objects: Path, backed_up_db: Path) -> int:
    """Copy ObjectStore blobs while skipping temp files (.object-*, *.tmp).

    If a non-temp object vanishes mid-copy, fail loudly whenever the backed-up
    SQLite database still references its content_hash.
    """
    if dst_objects.exists():
        shutil.rmtree(dst_objects)
    dst_objects.mkdir(parents=True, exist_ok=True)
    referenced = _referenced_content_hashes(backed_up_db)
    copied = 0
    for src_file in sorted(src_objects.rglob("*")):
        if src_file.is_dir():
            continue
        if _is_temp_object_name(src_file.name):
            continue
        rel = src_file.relative_to(src_objects)
        dst_file = dst_objects / rel
        dst_file.parent.mkdir(parents=True, exist_ok=True)
        try:
            shutil.copy2(src_file, dst_file)
            copied += 1
        except FileNotFoundError as exc:
            sharded_hash = f"{src_file.parent.name}{src_file.name}"
            if (
                sharded_hash in referenced
                or src_file.name in referenced
                or src_file.stem in referenced
            ):
                raise RuntimeError(
                    f"Referenced evidence object vanished during backup: {rel}"
                ) from exc
    if referenced:
        present: set[str] = set()
        for dst_file in dst_objects.rglob("*"):
            if dst_file.is_file():
                present.add(f"{dst_file.parent.name}{dst_file.name}")
                present.add(dst_file.name)
                present.add(dst_file.stem)
        missing = sorted(h for h in referenced if h not in present)
        if missing:
            raise RuntimeError(
                f"Backup incomplete: {len(missing)} evidence object(s) referenced by "
                f"backed-up database are missing from backup (first: {missing[0][:12]})"
            )
    return copied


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
        object_count = _copy_objects_safe(
            src_objects, dst_objects, backup_dir / "memories.sqlite3"
        )

    tombstone_log_path = data_dir / "tombstones.jsonl"
    tombstone_pos = {"count": 0, "head_hash": "0" * 64}
    if tombstone_log_path.exists():
        from memory_engine.storage.tombstone_log import TombstoneLog

        tl = TombstoneLog(tombstone_log_path)
        tombstone_pos = tl.current_position()
        shutil.copy2(tombstone_log_path, backup_dir / "tombstones.jsonl")

    manifest = {
        "created_at": datetime.now(UTC).isoformat(),
        "databases": checksums,
        "object_count": object_count,
        "tombstone_log": tombstone_pos,
    }
    (backup_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8"
    )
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
    parser = argparse.ArgumentParser(
        description="Online backup for Cognitive Memory Engine"
    )
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--backup-dir", type=Path, required=True)
    args = parser.parse_args()
    manifest = create_online_backup(args.data_dir, args.backup_dir)
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()

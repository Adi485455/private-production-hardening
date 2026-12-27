"""Append-only, hash-chained JSONL erasure tombstone log independent of main SQLite."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from datetime import UTC, datetime
from pathlib import Path
from threading import RLock


class TombstoneLog:
    """Durable, tamper-evident JSONL log of erasure tombstones (zero memory content)."""

    GENESIS_HASH = "0" * 64

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = RLock()

    def _last_hash_and_offset(self) -> tuple[str, int]:
        if not self.path.exists():
            return self.GENESIS_HASH, 0
        last_hash = self.GENESIS_HASH
        count = 0
        with self.path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                entry = json.loads(line)
                last_hash = entry["entry_hash"]
                count += 1
        return last_hash, count

    @staticmethod
    def _compute_hash(prev_hash: str, payload: dict[str, object]) -> str:
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(f"{prev_hash}:{body}".encode()).hexdigest()

    def append(
        self,
        *,
        tombstone_id: str,
        scope_type: str,
        target_id: str,
        target_tenant_id: str,
        reason: str = "user_request",
    ) -> dict[str, object]:
        """Append a hash-chained tombstone entry before erasure runs."""
        with self._lock:
            prev_hash, idx = self._last_hash_and_offset()
            payload: dict[str, object] = {
                "seq": idx + 1,
                "tombstone_id": tombstone_id,
                "scope_type": scope_type,
                "target_id": target_id,
                "target_tenant_id": target_tenant_id,
                "reason": reason,
                "recorded_at": datetime.now(UTC).isoformat(),
            }
            entry_hash = self._compute_hash(prev_hash, payload)
            record = {**payload, "prev_hash": prev_hash, "entry_hash": entry_hash}
            with self.path.open("a", encoding="utf-8") as f:
                f.write(json.dumps(record, sort_keys=True) + "\n")
                f.flush()
                os.fsync(f.fileno())
            return record

    def read_all(self) -> list[dict[str, object]]:
        """Read and return all tombstone entries."""
        if not self.path.exists():
            return []
        entries: list[dict[str, object]] = []
        with self.path.open("r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    entries.append(json.loads(line))
        return entries

    def verify_chain(self) -> bool:
        """Verify every entry's SHA-256 hash link from genesis to head."""
        prev = self.GENESIS_HASH
        for entry in self.read_all():
            if entry.get("prev_hash") != prev:
                return False
            expected_hash = entry.get("entry_hash")
            payload = {
                k: v for k, v in entry.items() if k not in {"prev_hash", "entry_hash"}
            }
            if self._compute_hash(prev, payload) != expected_hash:
                return False
            prev = str(expected_hash)
        return True

    def current_position(self) -> dict[str, object]:
        """Return current chain head hash and entry count for backup manifests."""
        last_hash, count = self._last_hash_and_offset()
        return {"count": count, "head_hash": last_hash}

    def sync_to(self, destination: str | Path) -> dict[str, object]:
        """Atomically copy this verified tombstone log to an offsite/backup destination."""
        dest = Path(destination)
        dest.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            if not self.path.exists():
                return {"synced": False, "count": 0, "head_hash": self.GENESIS_HASH}
            if not self.verify_chain():
                raise RuntimeError("Refusing to sync tampered tombstone log")
            tmp = dest.with_suffix(dest.suffix + ".tmp")
            shutil.copy2(self.path, tmp)
            os.replace(tmp, dest)
            return {"synced": True, **self.current_position()}

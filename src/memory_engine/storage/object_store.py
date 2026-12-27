"""Content-addressed storage for immutable evidence objects with per-tenant isolation."""

from __future__ import annotations

import hashlib
import os
import re
import shutil
import tempfile
import time
from pathlib import Path

_SAFE_TENANT_RE = re.compile(r"^[A-Za-z0-9._-]{1,128}$")
_HEX2_RE = re.compile(r"^[0-9a-f]{2}$")


class ObjectStore:
    """Store and retrieve raw evidence using per-tenant SHA-256 content paths."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.migrate_legacy_layout()

    @staticmethod
    def _validate_tenant_id(tenant_id: str) -> str:
        if not _SAFE_TENANT_RE.match(tenant_id) or tenant_id in {".", ".."}:
            raise ValueError(f"Invalid tenant_id for ObjectStore: {tenant_id!r}")
        return tenant_id

    @staticmethod
    def content_hash(content: bytes) -> str:
        """Return the SHA-256 hash of the supplied bytes."""
        return hashlib.sha256(content).hexdigest()

    def migrate_legacy_layout(self) -> int:
        """Move legacy <root>/<2hex>/<62hex> blobs into <root>/default/<2hex>/<62hex>."""
        moved = 0
        if not self.root.exists():
            return 0
        default_dir = self.root / "default"
        for entry in list(self.root.iterdir()):
            if not entry.is_dir() or not _HEX2_RE.match(entry.name):
                continue
            target_prefix = default_dir / entry.name
            target_prefix.mkdir(parents=True, exist_ok=True)
            for obj_file in list(entry.iterdir()):
                if not obj_file.is_file() or obj_file.name.startswith("."):
                    continue
                dest = target_prefix / obj_file.name
                if not dest.exists():
                    shutil.move(str(obj_file), str(dest))
                    moved += 1
                else:
                    obj_file.unlink(missing_ok=True)
            try:
                entry.rmdir()
            except OSError:
                pass
        return moved

    def _path_for(self, content_hash: str, *, tenant_id: str = "default") -> Path:
        """Resolve a valid SHA-256 hash and tenant_id to its object path."""
        tenant = self._validate_tenant_id(tenant_id)
        if len(content_hash) != 64 or any(
            c not in "0123456789abcdef" for c in content_hash
        ):
            raise ValueError("Invalid SHA-256 content hash")

        return self.root / tenant / content_hash[:2] / content_hash[2:]

    def put(self, content: bytes, *, tenant_id: str = "default") -> str:
        """Persist content under tenant_id and return its SHA-256 hash."""
        if not isinstance(content, bytes):
            raise TypeError("Object content must be bytes")

        digest = self.content_hash(content)
        destination = self._path_for(digest, tenant_id=tenant_id)

        if destination.exists():
            return digest

        destination.parent.mkdir(parents=True, exist_ok=True)

        fd, temporary_name = tempfile.mkstemp(
            prefix=".object-",
            dir=destination.parent,
        )
        temporary_path = Path(temporary_name)

        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(content)
                handle.flush()
                os.fsync(handle.fileno())

            try:
                os.link(temporary_path, destination)
            except FileExistsError:
                pass
        finally:
            temporary_path.unlink(missing_ok=True)

        return digest

    def get(self, content_hash: str, *, tenant_id: str = "default") -> bytes:
        """Retrieve an object for tenant_id and verify its content hash."""
        path = self._path_for(content_hash, tenant_id=tenant_id)

        try:
            content = path.read_bytes()
        except FileNotFoundError as exc:
            raise KeyError(f"Object not found: {content_hash}") from exc

        actual_hash = self.content_hash(content)

        if actual_hash != content_hash:
            raise ValueError("Stored object failed content hash verification")

        return content

    def exists(self, content_hash: str, *, tenant_id: str = "default") -> bool:
        """Return whether the object exists for tenant_id."""
        return self._path_for(content_hash, tenant_id=tenant_id).is_file()

    def list_tenant_hashes(self) -> set[tuple[str, str]]:
        """Return all (tenant_id, sha256_hash) pairs stored on disk."""
        pairs: set[tuple[str, str]] = set()
        if not self.root.exists():
            return pairs
        for tenant_dir in self.root.iterdir():
            if not tenant_dir.is_dir() or not _SAFE_TENANT_RE.match(tenant_dir.name):
                continue
            for prefix_dir in tenant_dir.iterdir():
                if not prefix_dir.is_dir() or not _HEX2_RE.match(prefix_dir.name):
                    continue
                for obj_file in prefix_dir.iterdir():
                    if not obj_file.is_file() or obj_file.name.startswith("."):
                        continue
                    candidate = prefix_dir.name + obj_file.name
                    if len(candidate) == 64 and all(
                        c in "0123456789abcdef" for c in candidate
                    ):
                        pairs.add((tenant_dir.name, candidate))
        return pairs

    def list_hashes(self, *, tenant_id: str | None = None) -> set[str]:
        """Return all valid SHA-256 object hashes (all tenants or one tenant)."""
        return {
            h
            for (t, h) in self.list_tenant_hashes()
            if tenant_id is None or t == tenant_id
        }

    def sweep_orphans(
        self,
        referenced_hashes: set[str] | set[tuple[str, str]],
        *,
        min_age_seconds: float | None = None,
    ) -> int:
        """Delete unreferenced blobs older than min_age_seconds (default 3600s)."""
        if min_age_seconds is None:
            min_age_seconds = float(
                os.getenv("MEMORY_OBJECT_GC_MIN_AGE_SECONDS", "3600")
            )
        if min_age_seconds < 0:
            raise ValueError("min_age_seconds must be non-negative")
        now = time.time()
        deleted = 0
        for tenant_id, content_hash in self.list_tenant_hashes():
            if (
                content_hash in referenced_hashes
                or (tenant_id, content_hash) in referenced_hashes
            ):
                continue
            path = self._path_for(content_hash, tenant_id=tenant_id)
            try:
                if (
                    min_age_seconds > 0.0
                    and (now - path.stat().st_mtime) < min_age_seconds
                ):
                    continue
                path.unlink(missing_ok=True)
                deleted += 1
            except FileNotFoundError:
                continue
        return deleted

    def delete_object(self, content_hash: str, *, tenant_id: str = "default") -> bool:
        """Delete a single object blob for tenant_id. Returns True if removed."""
        path = self._path_for(content_hash, tenant_id=tenant_id)
        if not path.is_file():
            return False
        path.unlink(missing_ok=True)
        return True

    def delete_tenant(self, tenant_id: str) -> int:
        """Remove all stored evidence blobs for tenant_id and return deleted file count."""
        tenant = self._validate_tenant_id(tenant_id)
        tenant_dir = self.root / tenant
        if not tenant_dir.exists():
            return 0
        count = sum(1 for p in tenant_dir.rglob("*") if p.is_file())
        shutil.rmtree(tenant_dir, ignore_errors=True)
        return count

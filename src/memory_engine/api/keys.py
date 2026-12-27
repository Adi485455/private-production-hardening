"""Salted-hash API key management backed by SQLite api_keys table."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from threading import RLock
from uuid import uuid4

from memory_engine.storage.migrations import (
    apply_sqlite_pragmas,
    run_migrations,
    validate_tenant_id,
)

VALID_SCOPES = frozenset({"read", "write", "tenant_admin", "platform_admin", "admin"})


def configured_key_pepper() -> str:
    """Return server-side HMAC pepper; required and >=16 chars in production."""
    pepper = os.getenv("MEMORY_KEY_PEPPER", "").strip()
    env = os.getenv("MEMORY_ENV", "development").strip().lower()
    if env == "production" and len(pepper) < 16:
        raise RuntimeError(
            "MEMORY_ENV=production requires MEMORY_KEY_PEPPER (>=16 characters)."
        )
    return pepper or "dev-only-pepper-change-in-prod"


@dataclass(frozen=True, slots=True)
class ApiKeyPrincipal:
    key_id: str
    tenant_id: str
    scopes: frozenset[str]


def _hash_secret(secret: str, salt_hex: str) -> str:
    pepper = configured_key_pepper().encode("utf-8")
    msg = f"{salt_hex}:{secret}".encode()
    return hmac.new(pepper, msg, hashlib.sha256).hexdigest()


class ApiKeyStore:
    """Persist salted-hash API keys with tenant binding, scopes, rotation, and revocation."""

    def __init__(self, database_path: str | Path) -> None:
        self.database_path = str(database_path)
        self._lock = RLock()
        self._conn: sqlite3.Connection | None = None
        if self.database_path != ":memory:":
            Path(self.database_path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            run_migrations(conn, check_integrity=False)

    def _ensure_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            conn = sqlite3.connect(
                self.database_path, timeout=10.0, check_same_thread=False
            )
            conn.row_factory = sqlite3.Row
            apply_sqlite_pragmas(conn)
            self._conn = conn
        return self._conn

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            conn = self._ensure_conn()
            try:
                yield conn
            except Exception:
                conn.rollback()
                raise
            else:
                conn.commit()

    def has_active_keys(self) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT 1 FROM api_keys WHERE revoked_at IS NULL LIMIT 1"
            ).fetchone()
        return row is not None

    def create_key(
        self,
        *,
        tenant_id: str,
        name: str,
        scopes: tuple[str, ...] | list[str] = ("read", "write"),
    ) -> tuple[str, str]:
        cleaned_scopes = tuple(
            dict.fromkeys(s.strip().lower() for s in scopes if s.strip())
        )
        if not cleaned_scopes or any(s not in VALID_SCOPES for s in cleaned_scopes):
            raise ValueError(
                f"Invalid scopes {scopes!r}; allowed: {sorted(VALID_SCOPES)}"
            )
        if not tenant_id.strip() or not name.strip():
            raise ValueError("tenant_id and name must be non-empty")
        cleaned_tenant = validate_tenant_id(tenant_id.strip())

        key_id = uuid4().hex[:16]
        secret = secrets.token_urlsafe(32)
        salt_hex = secrets.token_bytes(16).hex()
        key_hash = _hash_secret(secret, salt_hex)
        now_iso = datetime.now(UTC).isoformat()

        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO api_keys(key_id, tenant_id, name, salt, key_hash, scopes_json, created_at, revoked_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, NULL)
                """,
                (
                    key_id,
                    cleaned_tenant,
                    name.strip(),
                    salt_hex,
                    key_hash,
                    json.dumps(list(cleaned_scopes)),
                    now_iso,
                ),
            )
            conn.commit()

        raw_key = f"cme_{key_id}_{secret}"
        return key_id, raw_key

    def verify_key(self, raw_key: str) -> ApiKeyPrincipal | None:
        if not raw_key.startswith("cme_"):
            return None
        parts = raw_key.split("_", 2)
        if len(parts) != 3:
            return None
        _, key_id, secret = parts
        if not key_id or not secret:
            return None

        with self._connect() as conn:
            row = conn.execute(
                "SELECT key_id, tenant_id, salt, key_hash, scopes_json, revoked_at FROM api_keys WHERE key_id = ?",
                (key_id,),
            ).fetchone()

        if row is None or row["revoked_at"] is not None:
            return None

        candidate_hash = _hash_secret(secret, row["salt"])
        if not hmac.compare_digest(candidate_hash, row["key_hash"]):
            return None

        return ApiKeyPrincipal(
            key_id=row["key_id"],
            tenant_id=row["tenant_id"],
            scopes=frozenset(json.loads(row["scopes_json"])),
        )

    def revoke_key(self, key_id: str) -> bool:
        now_iso = datetime.now(UTC).isoformat()
        with self._connect() as conn:
            cur = conn.execute(
                "UPDATE api_keys SET revoked_at = ? WHERE key_id = ? AND revoked_at IS NULL",
                (now_iso, key_id),
            )
            conn.commit()
        return cur.rowcount == 1

    def rotate_key(self, key_id: str) -> tuple[str, str]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT tenant_id, name, scopes_json, revoked_at FROM api_keys WHERE key_id = ?",
                (key_id,),
            ).fetchone()
        if row is None or row["revoked_at"] is not None:
            raise KeyError(f"Active API key not found: {key_id}")
        self.revoke_key(key_id)
        return self.create_key(
            tenant_id=row["tenant_id"],
            name=row["name"],
            scopes=tuple(json.loads(row["scopes_json"])),
        )

    def list_keys(self, *, tenant_id: str | None = None) -> list[dict[str, object]]:
        with self._connect() as conn:
            if tenant_id is None:
                rows = conn.execute(
                    "SELECT key_id, tenant_id, name, scopes_json, created_at, revoked_at FROM api_keys ORDER BY created_at"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT key_id, tenant_id, name, scopes_json, created_at, revoked_at FROM api_keys WHERE tenant_id = ? ORDER BY created_at",
                    (tenant_id,),
                ).fetchall()
        return [
            {
                "key_id": r["key_id"],
                "tenant_id": r["tenant_id"],
                "name": r["name"],
                "scopes": json.loads(r["scopes_json"]),
                "created_at": r["created_at"],
                "revoked_at": r["revoked_at"],
            }
            for r in rows
        ]

    def get_key_metadata(self, key_id: str) -> dict[str, object] | None:
        with self._connect() as conn:
            r = conn.execute(
                "SELECT key_id, tenant_id, name, scopes_json, created_at, revoked_at FROM api_keys WHERE key_id = ?",
                (key_id,),
            ).fetchone()
        if r is None:
            return None
        return {
            "key_id": r["key_id"],
            "tenant_id": r["tenant_id"],
            "name": r["name"],
            "scopes": json.loads(r["scopes_json"]),
            "created_at": r["created_at"],
            "revoked_at": r["revoked_at"],
        }

    def record_admin_audit(
        self,
        *,
        actor_key_id: str,
        actor_tenant_id: str,
        actor_role: str,
        action: str,
        target_tenant_id: str | None = None,
        target_resource_id: str | None = None,
        details: dict[str, object] | None = None,
    ) -> str:
        """Append an immutable admin audit log entry (no secrets)."""
        audit_id = uuid4().hex
        now_iso = datetime.now(UTC).isoformat()
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO admin_audit_log(
                    audit_id, actor_key_id, actor_tenant_id, actor_role,
                    action, target_tenant_id, target_resource_id, occurred_at, details_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    audit_id,
                    actor_key_id,
                    actor_tenant_id,
                    actor_role,
                    action,
                    target_tenant_id,
                    target_resource_id,
                    now_iso,
                    json.dumps(details or {}, sort_keys=True),
                ),
            )
            conn.commit()
        return audit_id

    def list_admin_audit_logs(self) -> list[dict[str, object]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM admin_audit_log ORDER BY occurred_at, audit_id"
            ).fetchall()
        return [
            {
                "audit_id": r["audit_id"],
                "actor_key_id": r["actor_key_id"],
                "actor_tenant_id": r["actor_tenant_id"],
                "actor_role": r["actor_role"],
                "action": r["action"],
                "target_tenant_id": r["target_tenant_id"],
                "target_resource_id": r["target_resource_id"],
                "occurred_at": r["occurred_at"],
                "details": json.loads(r["details_json"]),
            }
            for r in rows
        ]

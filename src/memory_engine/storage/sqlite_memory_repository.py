"""Transactional SQLite storage for canonical memories and domain events."""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from threading import RLock
from typing import Any

from memory_engine.kernel.events import (
    MemoryDomainEvent,
    MemoryEventType,
)
from memory_engine.kernel.ids import (
    EntityId,
    EventId,
    EvidenceId,
    MemoryId,
)
from memory_engine.kernel.models import (
    Entity,
    Evidence,
    Memory,
    MemoryStatus,
    MemoryType,
)
from memory_engine.storage.canonical_repository import (
    DuplicateMemoryError,
    MemoryVersionConflictError,
    TenantQuotaExceededError,
)
from memory_engine.storage.migrations import (
    apply_sqlite_pragmas,
    normalize_content_hash,
    run_migrations,
)


class SQLiteMemoryRepository:
    """Persist canonical memories and events transactionally."""

    def __init__(self, database_path: str | Path) -> None:
        self.database_path = str(database_path)
        self._lock = RLock()
        self._read_local = threading.local()

        if self.database_path != ":memory:":
            Path(self.database_path).parent.mkdir(
                parents=True,
                exist_ok=True,
            )

        with self._connect() as connection:
            run_migrations(
                connection,
                check_integrity=(self.database_path != ":memory:"),
            )

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(
            self.database_path,
            timeout=10.0,
        )
        connection.row_factory = sqlite3.Row
        apply_sqlite_pragmas(connection)
        try:
            yield connection
        except Exception:
            connection.rollback()
            raise
        else:
            connection.commit()
        finally:
            connection.close()

    @staticmethod
    def _serialize_memory(memory: Memory) -> str:
        data = {
            "content": memory.content,
            "memory_type": memory.memory_type.value,
            "evidence_ids": [str(item) for item in memory.evidence_ids],
            "created_at": memory.created_at.isoformat(),
            "updated_at": memory.updated_at.isoformat(),
            "learned_at": memory.learned_at.isoformat(),
            "valid_from": (
                memory.valid_from.isoformat() if memory.valid_from else None
            ),
            "valid_until": (
                memory.valid_until.isoformat() if memory.valid_until else None
            ),
            "status": memory.status.value,
            "version": memory.version,
            "importance": memory.importance,
            "confidence": memory.confidence,
            "scope": memory.scope,
            "tenant_id": memory.tenant_id,
            "entity_ids": [str(item) for item in memory.entity_ids],
            "supersedes": [str(item) for item in memory.supersedes],
            "metadata": memory.metadata,
        }

        return json.dumps(
            data,
            ensure_ascii=False,
            sort_keys=True,
        )

    @staticmethod
    def _deserialize_memory(
        memory_id: str,
        record_json: str,
    ) -> Memory:
        try:
            data = json.loads(record_json)

            return Memory(
                memory_id=MemoryId(value=memory_id),
                content=data["content"],
                memory_type=MemoryType(data["memory_type"]),
                evidence_ids=tuple(
                    EvidenceId(value=value) for value in data["evidence_ids"]
                ),
                created_at=datetime.fromisoformat(data["created_at"]),
                updated_at=datetime.fromisoformat(data["updated_at"]),
                learned_at=datetime.fromisoformat(data["learned_at"]),
                valid_from=(
                    datetime.fromisoformat(data["valid_from"])
                    if data.get("valid_from")
                    else None
                ),
                valid_until=(
                    datetime.fromisoformat(data["valid_until"])
                    if data.get("valid_until")
                    else None
                ),
                status=MemoryStatus(data["status"]),
                version=data["version"],
                importance=data["importance"],
                confidence=data["confidence"],
                scope=data["scope"],
                tenant_id=data.get("tenant_id", "default"),
                entity_ids=tuple(
                    EntityId(value=value) for value in data.get("entity_ids", [])
                ),
                supersedes=tuple(
                    MemoryId(value=value) for value in data.get("supersedes", [])
                ),
                metadata=data.get("metadata", {}),
            )
        except (
            KeyError,
            TypeError,
            ValueError,
            json.JSONDecodeError,
        ) as exc:
            raise RuntimeError(f"Invalid SQLite memory record: {memory_id}") from exc

    @staticmethod
    def _serialize_event(event: MemoryDomainEvent) -> str:
        data = {
            "event_id": str(event.event_id),
            "event_type": event.event_type.value,
            "memory_id": str(event.memory_id),
            "memory_version": event.memory_version,
            "occurred_at": event.occurred_at.isoformat(),
            "operation_id": event.operation_id,
            "metadata": event.metadata,
        }

        return json.dumps(
            data,
            ensure_ascii=False,
            sort_keys=True,
        )

    @staticmethod
    def _deserialize_event(
        record_json: str,
    ) -> MemoryDomainEvent:
        try:
            data = json.loads(record_json)

            return MemoryDomainEvent(
                event_id=EventId(value=data["event_id"]),
                event_type=MemoryEventType(data["event_type"]),
                memory_id=MemoryId(value=data["memory_id"]),
                memory_version=int(data["memory_version"]),
                occurred_at=datetime.fromisoformat(data["occurred_at"]),
                operation_id=data.get("operation_id"),
                metadata=data.get("metadata", {}),
            )
        except (
            KeyError,
            TypeError,
            ValueError,
            json.JSONDecodeError,
        ) as exc:
            raise RuntimeError("Invalid SQLite domain event record") from exc

    @staticmethod
    def _validate_event(
        memory: Memory,
        event: MemoryDomainEvent,
    ) -> None:
        if event.memory_id != memory.memory_id:
            raise ValueError("Event memory ID must match the memory")

        if event.memory_version != memory.version:
            raise ValueError("Event version must match the memory")

    def create(
        self,
        memory: Memory,
        event: MemoryDomainEvent,
        *,
        evidence: Evidence | None = None,
    ) -> Memory:
        """Atomically create a memory, optional evidence metadata, and its creation event."""
        self._validate_event(memory, event)

        if event.event_type != MemoryEventType.MEMORY_CREATED:
            raise ValueError("A new memory requires a MEMORY_CREATED event")

        with self._lock, self._connect() as connection:
            try:
                connection.execute("BEGIN IMMEDIATE")

                max_memories = int(os.getenv("MEMORY_TENANT_MAX_MEMORIES", "0"))
                if max_memories > 0:
                    cur_count = connection.execute(
                        "SELECT COUNT(*) FROM memories WHERE tenant_id = ?",
                        (memory.tenant_id,),
                    ).fetchone()[0]
                    if int(cur_count) >= max_memories:
                        raise TenantQuotaExceededError(
                            "Tenant memory storage quota exceeded"
                        )

                if evidence is not None:
                    self._insert_evidence(connection, evidence)

                connection.execute(
                    """
                    INSERT INTO memories(
                        memory_id, version, tenant_id, scope, status, normalized_hash, record_json
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        str(memory.memory_id),
                        memory.version,
                        memory.tenant_id,
                        memory.scope,
                        memory.status.value,
                        normalize_content_hash(memory.content),
                        self._serialize_memory(memory),
                    ),
                )

                self._insert_event(connection, event, tenant_id=memory.tenant_id)
                self._enqueue_index_sync(connection, memory)
                connection.commit()

            except sqlite3.IntegrityError as exc:
                connection.rollback()
                if "normalized_hash" in str(exc) or "idx_memories_active_dedup" in str(
                    exc
                ):
                    existing = connection.execute(
                        "SELECT memory_id FROM memories WHERE tenant_id = ? AND scope = ? AND status = 'active' AND normalized_hash = ?",
                        (
                            memory.tenant_id,
                            memory.scope,
                            normalize_content_hash(memory.content),
                        ),
                    ).fetchone()
                    raise DuplicateMemoryError(
                        "An equivalent active memory already exists.",
                        existing_memory_id=existing["memory_id"] if existing else None,
                    ) from exc
                raise
            except Exception:
                connection.rollback()
                raise

        return memory

    @staticmethod
    def _insert_evidence(connection: sqlite3.Connection, evidence: Evidence) -> None:
        connection.execute(
            """
            INSERT INTO evidence_records(
                evidence_id, source, content_hash, observed_at,
                source_uri, source_span, metadata_json
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(evidence.evidence_id),
                evidence.source,
                evidence.content_hash,
                evidence.observed_at.isoformat(),
                evidence.source_uri,
                evidence.source_span,
                json.dumps(evidence.metadata, ensure_ascii=False, sort_keys=True),
            ),
        )

    def get_evidence(self, evidence_id: EvidenceId) -> Evidence:
        """Retrieve one evidence record from SQLite (lock-free on WAL read connection)."""
        sql = """
            SELECT evidence_id, source, content_hash, observed_at,
                   source_uri, source_span, metadata_json
            FROM evidence_records
            WHERE evidence_id = ?
        """
        if self.database_path == ":memory:":
            with self._connect() as connection:
                row = connection.execute(sql, (str(evidence_id),)).fetchone()
        else:
            row = self._read_connection().execute(sql, (str(evidence_id),)).fetchone()
        if row is None:
            raise KeyError(f"Evidence not found: {evidence_id}")
        return Evidence(
            evidence_id=EvidenceId(value=row["evidence_id"]),
            source=row["source"],
            content_hash=row["content_hash"],
            observed_at=datetime.fromisoformat(row["observed_at"]),
            source_uri=row["source_uri"],
            source_span=row["source_span"],
            metadata=json.loads(row["metadata_json"]),
        )

    def list_referenced_evidence_hashes(self) -> set[str]:
        """Return all content hashes referenced by evidence_records in SQLite."""
        with self._lock, self._connect() as connection:
            rows = connection.execute(
                "SELECT DISTINCT content_hash FROM evidence_records"
            ).fetchall()
        return {row["content_hash"] for row in rows}

    def create_superseding(
        self,
        memory: Memory,
        creation_event: MemoryDomainEvent,
        superseded: Memory,
        transition_event: MemoryDomainEvent,
        *,
        expected_version: int,
        evidence: Evidence | None = None,
    ) -> tuple[Memory, Memory]:
        """Atomically add a replacement and supersede its prior version."""
        self._validate_event(memory, creation_event)
        self._validate_event(superseded, transition_event)
        if creation_event.event_type != MemoryEventType.MEMORY_CREATED:
            raise ValueError("Replacement requires a MEMORY_CREATED event")
        if transition_event.event_type != MemoryEventType.MEMORY_SUPERSEDED:
            raise ValueError("Prior memory requires a superseded event")
        if (
            superseded.version != expected_version + 1
            or superseded.status != MemoryStatus.SUPERSEDED
        ):
            raise ValueError("Invalid superseded memory version or status")

        with self._lock, self._connect() as connection:
            try:
                connection.execute("BEGIN IMMEDIATE")
                row = connection.execute(
                    "SELECT version, record_json FROM memories WHERE memory_id = ?",
                    (str(superseded.memory_id),),
                ).fetchone()
                if row is None:
                    raise KeyError(f"Memory not found: {superseded.memory_id}")
                if row["version"] != expected_version:
                    raise MemoryVersionConflictError(
                        f"Expected version {expected_version}; found {row['version']}"
                    )
                current = self._deserialize_memory(
                    str(superseded.memory_id), row["record_json"]
                )
                if superseded.created_at != current.created_at:
                    raise ValueError("created_at cannot change")

                if evidence is not None:
                    self._insert_evidence(connection, evidence)

                connection.execute(
                    "INSERT INTO memories(memory_id, version, tenant_id, scope, status, normalized_hash, record_json) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        str(memory.memory_id),
                        memory.version,
                        memory.tenant_id,
                        memory.scope,
                        memory.status.value,
                        normalize_content_hash(memory.content),
                        self._serialize_memory(memory),
                    ),
                )
                connection.execute(
                    "UPDATE memories SET version = ?, scope = ?, status = ?, normalized_hash = ?, record_json = ? WHERE memory_id = ?",
                    (
                        superseded.version,
                        superseded.scope,
                        superseded.status.value,
                        normalize_content_hash(superseded.content),
                        self._serialize_memory(superseded),
                        str(superseded.memory_id),
                    ),
                )
                self._insert_event(
                    connection, creation_event, tenant_id=memory.tenant_id
                )
                self._insert_event(
                    connection, transition_event, tenant_id=superseded.tenant_id
                )
                self._enqueue_index_sync(connection, memory)
                self._enqueue_index_sync(connection, superseded)
                connection.commit()
            except Exception:
                connection.rollback()
                raise
        return memory, superseded

    @staticmethod
    def _enqueue_index_sync(
        connection: sqlite3.Connection,
        memory: Memory,
    ) -> None:
        """Record the latest memory version requiring index synchronization."""
        connection.execute(
            """
            INSERT INTO index_sync_jobs (
                memory_id,
                requested_version,
                attempts,
                last_error,
                updated_at,
                status
            )
            VALUES (?, ?, 0, NULL, ?, 'pending')
            ON CONFLICT(memory_id) DO UPDATE SET
                requested_version = excluded.requested_version,
                attempts = 0,
                last_error = NULL,
                status = 'pending',
                updated_at = excluded.updated_at
            """,
            (
                str(memory.memory_id),
                memory.version,
                memory.updated_at.isoformat(),
            ),
        )

    def update(
        self,
        memory: Memory,
        event: MemoryDomainEvent,
        *,
        expected_version: int,
        evidence: Evidence | None = None,
    ) -> Memory:
        """Atomically update a memory and append its event."""
        self._validate_event(memory, event)

        with self._lock, self._connect() as connection:
            try:
                connection.execute("BEGIN IMMEDIATE")
                if evidence is not None:
                    self._insert_evidence(connection, evidence)

                row = connection.execute(
                    """
                    SELECT version
                    FROM memories
                    WHERE memory_id = ?
                    """,
                    (str(memory.memory_id),),
                ).fetchone()

                if row is None:
                    raise KeyError(f"Memory not found: {memory.memory_id}")

                # Check the stored version first.
                if row["version"] != expected_version:
                    raise MemoryVersionConflictError(
                        f"Expected version {expected_version}; found {row['version']}"
                    )

                # Only a valid, current update reaches this check.
                if memory.version != expected_version + 1:
                    raise ValueError("Updated version must be expected_version + 1")

                if event.event_type == MemoryEventType.MEMORY_CREATED:
                    raise ValueError("An update cannot use MEMORY_CREATED")

                connection.execute(
                    """
                    UPDATE memories
                    SET version = ?, scope = ?, status = ?, normalized_hash = ?, record_json = ?
                    WHERE memory_id = ?
                    """,
                    (
                        memory.version,
                        memory.scope,
                        memory.status.value,
                        normalize_content_hash(memory.content),
                        self._serialize_memory(memory),
                        str(memory.memory_id),
                    ),
                )

                self._insert_event(connection, event, tenant_id=memory.tenant_id)
                self._enqueue_index_sync(connection, memory)
                connection.commit()

            except sqlite3.IntegrityError as exc:
                connection.rollback()
                if "memories.scope, memories.normalized_hash" in str(
                    exc
                ) or "idx_memories_active_dedup" in str(exc):
                    existing = connection.execute(
                        "SELECT memory_id FROM memories WHERE scope = ? AND status = 'active' AND normalized_hash = ?",
                        (memory.scope, normalize_content_hash(memory.content)),
                    ).fetchone()
                    raise DuplicateMemoryError(
                        "An equivalent active memory already exists.",
                        existing_memory_id=existing["memory_id"] if existing else None,
                    ) from exc
                raise
            except Exception:
                connection.rollback()
                raise

        return memory

    def transition(
        self,
        memory: Memory,
        event: MemoryDomainEvent,
        *,
        expected_version: int,
    ) -> Memory:
        """Atomically persist a lifecycle transition and its event."""
        self._validate_event(memory, event)

        allowed_events = {
            MemoryEventType.MEMORY_SUPERSEDED,
            MemoryEventType.MEMORY_ARCHIVED,
        }

        if event.event_type not in allowed_events:
            raise ValueError("Transition requires a superseded or archived event")

        with self._lock, self._connect() as connection:
            try:
                connection.execute("BEGIN IMMEDIATE")

                row = connection.execute(
                    """
                    SELECT version, record_json
                    FROM memories
                    WHERE memory_id = ?
                    """,
                    (str(memory.memory_id),),
                ).fetchone()

                if row is None:
                    raise KeyError(f"Memory not found: {memory.memory_id}")

                if row["version"] != expected_version:
                    raise MemoryVersionConflictError(
                        f"Expected version {expected_version}; found {row['version']}"
                    )

                if memory.version != expected_version + 1:
                    raise ValueError("Updated version must be expected_version + 1")

                current = self._deserialize_memory(
                    str(memory.memory_id),
                    row["record_json"],
                )

                if memory.created_at != current.created_at:
                    raise ValueError("created_at cannot change")

                expected_status = {
                    MemoryEventType.MEMORY_SUPERSEDED: (MemoryStatus.SUPERSEDED),
                    MemoryEventType.MEMORY_ARCHIVED: (MemoryStatus.ARCHIVED),
                }[event.event_type]

                if memory.status != expected_status:
                    raise ValueError("Memory status does not match transition event")

                connection.execute(
                    """
                    UPDATE memories
                    SET version = ?, scope = ?, status = ?, normalized_hash = ?, record_json = ?
                    WHERE memory_id = ?
                    """,
                    (
                        memory.version,
                        memory.scope,
                        memory.status.value,
                        normalize_content_hash(memory.content),
                        self._serialize_memory(memory),
                        str(memory.memory_id),
                    ),
                )

                self._insert_event(connection, event, tenant_id=memory.tenant_id)
                self._enqueue_index_sync(connection, memory)
                connection.commit()

            except sqlite3.IntegrityError as exc:
                connection.rollback()
                if "memories.scope, memories.normalized_hash" in str(
                    exc
                ) or "idx_memories_active_dedup" in str(exc):
                    existing = connection.execute(
                        "SELECT memory_id FROM memories WHERE scope = ? AND status = 'active' AND normalized_hash = ?",
                        (memory.scope, normalize_content_hash(memory.content)),
                    ).fetchone()
                    raise DuplicateMemoryError(
                        "An equivalent active memory already exists.",
                        existing_memory_id=existing["memory_id"] if existing else None,
                    ) from exc
                raise
            except Exception:
                connection.rollback()
                raise

        return memory

    @staticmethod
    def _insert_event(
        connection: sqlite3.Connection,
        event: MemoryDomainEvent,
        *,
        tenant_id: str = "default",
    ) -> None:
        connection.execute(
            """
            INSERT INTO domain_events(
                event_id,
                memory_id,
                memory_version,
                occurred_at,
                tenant_id,
                record_json
            )
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                str(event.event_id),
                str(event.memory_id),
                event.memory_version,
                event.occurred_at.isoformat(),
                tenant_id,
                SQLiteMemoryRepository._serialize_event(event),
            ),
        )

    def _read_connection(self) -> sqlite3.Connection:
        """Return a thread-local reusable read connection (avoids per-call open/PRAGMA overhead)."""
        if self.database_path == ":memory:":
            raise RuntimeError("Use _connect() for :memory: databases")
        conn = getattr(self._read_local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.database_path, timeout=30.0)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout = 30000")
            conn.execute("PRAGMA query_only = ON")
            self._read_local.conn = conn
        return conn

    def get(self, memory_id: MemoryId, *, tenant_id: str | None = None) -> Memory:
        """Retrieve a canonical memory, optionally enforcing tenant isolation.

        WAL mode allows concurrent readers without blocking writers or other readers.
        """
        if self.database_path == ":memory:":
            with self._connect() as connection:
                return self._get_on_conn(connection, memory_id, tenant_id=tenant_id)
        return self._get_on_conn(
            self._read_connection(), memory_id, tenant_id=tenant_id
        )

    def get_many(
        self,
        memory_ids: list[str] | tuple[str, ...],
        *,
        tenant_id: str | None = None,
    ) -> dict[str, Memory]:
        """Fetch multiple canonical memories in one batched SQL query on the read connection."""
        unique_ids = list(dict.fromkeys(str(mid) for mid in memory_ids if mid))
        if not unique_ids:
            return {}
        results: dict[str, Memory] = {}
        # SQLite parameter limit safety (default 999): chunk cleanly if ever exceeded.
        chunk_size = 500

        def _fetch(connection: sqlite3.Connection) -> None:
            for i in range(0, len(unique_ids), chunk_size):
                chunk = unique_ids[i : i + chunk_size]
                placeholders = ",".join("?" for _ in chunk)
                if tenant_id is None:
                    sql = f"SELECT memory_id, record_json FROM memories WHERE memory_id IN ({placeholders})"
                    params: tuple[Any, ...] = tuple(chunk)
                else:
                    sql = f"SELECT memory_id, record_json FROM memories WHERE tenant_id = ? AND memory_id IN ({placeholders})"
                    params = (tenant_id, *chunk)
                for row in connection.execute(sql, params).fetchall():
                    mid = str(row["memory_id"])
                    results[mid] = self._deserialize_memory(mid, row["record_json"])

        if self.database_path == ":memory:":
            with self._connect() as connection:
                _fetch(connection)
        else:
            _fetch(self._read_connection())
        return results

    def _get_on_conn(
        self,
        connection: sqlite3.Connection,
        memory_id: MemoryId,
        *,
        tenant_id: str | None = None,
    ) -> Memory:
        if tenant_id is None:
            row = connection.execute(
                "SELECT record_json FROM memories WHERE memory_id = ?",
                (str(memory_id),),
            ).fetchone()
        else:
            row = connection.execute(
                "SELECT record_json FROM memories WHERE memory_id = ? AND tenant_id = ?",
                (str(memory_id), tenant_id),
            ).fetchone()

        if row is None:
            raise KeyError(f"Memory not found: {memory_id}")

        return self._deserialize_memory(
            str(memory_id),
            row["record_json"],
        )

    def list_memories(self, *, tenant_id: str | None = None) -> tuple[Memory, ...]:
        """Return canonical memories, optionally filtered by tenant_id (lock-free WAL read)."""
        with self._connect() as connection:
            if tenant_id is None:
                rows = connection.execute(
                    "SELECT memory_id, record_json FROM memories ORDER BY memory_id"
                ).fetchall()
            else:
                rows = connection.execute(
                    "SELECT memory_id, record_json FROM memories WHERE tenant_id = ? ORDER BY memory_id",
                    (tenant_id,),
                ).fetchall()

        return tuple(
            self._deserialize_memory(
                row["memory_id"],
                row["record_json"],
            )
            for row in rows
        )

    def list_scoped_memories(
        self,
        *,
        tenant_id: str,
        scope: str | None = None,
        status: str | None = None,
        limit: int | None = None,
    ) -> tuple[Memory, ...]:
        """Return bounded, indexed memories filtered in SQL by tenant_id, scope, and status."""
        clauses = ["tenant_id = ?"]
        params: list[Any] = [tenant_id]
        if scope is not None:
            clauses.append("scope = ?")
            params.append(scope)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        sql = f"SELECT memory_id, record_json FROM memories WHERE {' AND '.join(clauses)} ORDER BY rowid DESC"
        if limit is not None:
            sql += " LIMIT ?"
            params.append(max(1, int(limit)))
        with self._connect() as connection:
            rows = connection.execute(sql, tuple(params)).fetchall()
        return tuple(
            self._deserialize_memory(row["memory_id"], row["record_json"])
            for row in rows
        )

    def sum_active_content_length(self, *, tenant_id: str, scope: str) -> int:
        """Return total character length of ACTIVE memory content for (tenant_id, scope)."""
        sql = """
            SELECT COALESCE(SUM(LENGTH(json_extract(record_json, '$.content'))), 0)
            FROM memories
            WHERE tenant_id = ? AND scope = ? AND status = 'active'
        """
        if self.database_path == ":memory:":
            with self._connect() as connection:
                row = connection.execute(sql, (tenant_id, scope)).fetchone()
        else:
            row = self._read_connection().execute(sql, (tenant_id, scope)).fetchone()
        return int(row[0]) if row and row[0] is not None else 0

    def list_events(self) -> tuple[MemoryDomainEvent, ...]:
        """Return all events in insertion order."""
        with self._lock, self._connect() as connection:
            rows = connection.execute(
                """
                SELECT record_json
                FROM domain_events
                ORDER BY rowid
                """
            ).fetchall()

        return tuple(self._deserialize_event(row["record_json"]) for row in rows)

    def list_events_for_memory(
        self,
        memory_id: MemoryId,
    ) -> tuple[MemoryDomainEvent, ...]:
        """Return events for one memory in insertion order."""
        with self._lock, self._connect() as connection:
            rows = connection.execute(
                """
                SELECT record_json
                FROM domain_events
                WHERE memory_id = ?
                ORDER BY rowid
                """,
                (str(memory_id),),
            ).fetchall()

        return tuple(self._deserialize_event(row["record_json"]) for row in rows)

    def upsert_dream_relationship(
        self,
        first_memory_id: str,
        second_memory_id: str,
        *,
        relation_type: str,
        confidence: float,
        reason: str = "",
    ) -> dict[str, Any]:
        """Persist a provenance-linked Dream relationship canonically."""
        from uuid import NAMESPACE_URL, uuid5

        if first_memory_id == second_memory_id:
            raise ValueError("A memory cannot relate to itself")
        if not 0.0 <= confidence <= 1.0:
            raise ValueError("confidence must be between 0 and 1")
        relation = relation_type.strip().lower()
        if not relation or not relation.replace("_", "").isalnum():
            raise ValueError("Invalid relationship type")
        first_id, second_id = sorted((first_memory_id, second_memory_id))
        relationship_id = str(
            uuid5(
                NAMESPACE_URL,
                f"cognitive-memory:{first_id}:{second_id}:{relation}",
            )
        )
        now = datetime.now().astimezone().isoformat()

        with self._lock, self._connect() as connection:
            rows = connection.execute(
                "SELECT memory_id, record_json FROM memories WHERE memory_id IN (?, ?)",
                (first_id, second_id),
            ).fetchall()
            if len(rows) != 2:
                raise KeyError("Relationship memory endpoint is missing")
            memories = {
                row["memory_id"]: self._deserialize_memory(
                    row["memory_id"], row["record_json"]
                )
                for row in rows
            }
            first, second = memories[first_id], memories[second_id]
            if (
                first.status != MemoryStatus.ACTIVE
                or second.status != MemoryStatus.ACTIVE
            ):
                raise ValueError("Dream relationships require active memories")
            if first.scope != second.scope:
                raise ValueError("Dream relationships cannot cross scopes")
            evidence_ids = sorted(
                {
                    str(evidence_id)
                    for memory in (first, second)
                    for evidence_id in memory.evidence_ids
                }
            )
            connection.execute(
                """
                INSERT INTO dream_relationships (
                    relationship_id, source_memory_id, target_memory_id,
                    relation_type, confidence, status, reason, evidence_ids_json,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, 'active', ?, ?, ?, ?)
                ON CONFLICT(relationship_id) DO UPDATE SET
                    confidence = excluded.confidence,
                    status = excluded.status,
                    reason = excluded.reason,
                    evidence_ids_json = excluded.evidence_ids_json,
                    updated_at = excluded.updated_at
                """,
                (
                    relationship_id,
                    first_id,
                    second_id,
                    relation,
                    confidence,
                    reason,
                    json.dumps(evidence_ids),
                    now,
                    now,
                ),
            )
            connection.commit()

        return {
            "relationship_id": relationship_id,
            "source_memory_id": first_id,
            "target_memory_id": second_id,
            "relation_type": relation,
            "confidence": confidence,
            "status": "active",
            "reason": reason,
            "evidence_ids": evidence_ids,
        }

    def list_dream_relationships(self) -> tuple[dict[str, Any], ...]:
        """Return canonical Dream relationships for graph reconstruction."""
        with self._lock, self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM dream_relationships ORDER BY relationship_id"
            ).fetchall()
        return tuple(
            {
                "relationship_id": row["relationship_id"],
                "source_memory_id": row["source_memory_id"],
                "target_memory_id": row["target_memory_id"],
                "relation_type": row["relation_type"],
                "confidence": row["confidence"],
                "status": row["status"],
                "reason": row["reason"],
                "evidence_ids": json.loads(row["evidence_ids_json"]),
            }
            for row in rows
        )

    def list_pending_index_sync_jobs(self) -> tuple[dict[str, Any], ...]:
        """Return every outstanding pending index synchronization job."""
        with self._lock, self._connect() as connection:
            rows = connection.execute(
                """
                SELECT memory_id, requested_version, attempts,
                       last_error, updated_at, status
                FROM index_sync_jobs
                WHERE status = 'pending'
                ORDER BY updated_at, memory_id
                """
            ).fetchall()
        return tuple(dict(row) for row in rows)

    def list_dead_letter_index_sync_jobs(self) -> tuple[dict[str, Any], ...]:
        """Return index synchronization jobs that exhausted max attempts."""
        with self._lock, self._connect() as connection:
            rows = connection.execute(
                """
                SELECT memory_id, requested_version, attempts,
                       last_error, updated_at, status
                FROM index_sync_jobs
                WHERE status = 'dead_letter'
                ORDER BY updated_at, memory_id
                """
            ).fetchall()
        return tuple(dict(row) for row in rows)

    def dead_letter_count(self) -> int:
        """Return count of dead-lettered index sync jobs."""
        with self._lock, self._connect() as connection:
            row = connection.execute(
                "SELECT COUNT(*) FROM index_sync_jobs WHERE status = 'dead_letter'"
            ).fetchone()
        return int(row[0]) if row else 0

    def pending_index_sync_count(self) -> int:
        """Return count of pending index sync jobs."""
        with self._lock, self._connect() as connection:
            row = connection.execute(
                "SELECT COUNT(*) FROM index_sync_jobs WHERE status = 'pending'"
            ).fetchone()
        return int(row[0]) if row else 0

    def list_retryable_index_sync_jobs(self) -> tuple[dict[str, Any], ...]:
        """Return outstanding jobs whose bounded retry delay has elapsed."""
        now = datetime.now().astimezone()
        retryable = []
        for row in self.list_pending_index_sync_jobs():
            delay = min(2 ** min(int(row["attempts"]), 8), 300)
            try:
                updated_at = datetime.fromisoformat(row["updated_at"])
                if updated_at.tzinfo is None:
                    updated_at = updated_at.replace(tzinfo=now.tzinfo)
            except (TypeError, ValueError):
                updated_at = now
            if (now - updated_at).total_seconds() >= delay:
                retryable.append(row)
        return tuple(retryable)

    def mark_index_sync_failure(
        self,
        memory_id: str,
        requested_version: int,
        error: str,
    ) -> None:
        """Record a failed attempt and dead-letter poison jobs at max attempts."""
        import logging
        import os

        max_attempts = max(1, int(os.getenv("MEMORY_INDEX_SYNC_MAX_ATTEMPTS", "10")))
        with self._lock, self._connect() as connection:
            connection.execute(
                """
                UPDATE index_sync_jobs
                SET attempts = attempts + 1,
                    last_error = ?,
                    updated_at = ?,
                    status = CASE
                        WHEN attempts + 1 >= ? THEN 'dead_letter'
                        ELSE 'pending'
                    END
                WHERE memory_id = ?
                  AND requested_version = ?
                """,
                (
                    error,
                    datetime.now().astimezone().isoformat(),
                    max_attempts,
                    memory_id,
                    requested_version,
                ),
            )
            row = connection.execute(
                "SELECT status, attempts FROM index_sync_jobs WHERE memory_id = ?",
                (memory_id,),
            ).fetchone()
            if row and row["status"] == "dead_letter":
                logging.getLogger(__name__).error(
                    "Index sync job moved to dead_letter: memory_id=%s attempts=%s",
                    memory_id,
                    row["attempts"],
                )

    def mark_index_sync_success(
        self,
        memory_id: str,
        requested_version: int,
    ) -> None:
        """Remove a job only if its requested version still matches."""
        with self._lock, self._connect() as connection:
            connection.execute(
                """
                DELETE FROM index_sync_jobs
                WHERE memory_id = ?
                  AND requested_version = ?
                """,
                (memory_id, requested_version),
            )

    def upsert_entity(self, entity: Entity) -> Entity:
        """Persist or update a canonical entity record."""
        payload = json.dumps(
            {
                "entity_id": str(entity.entity_id),
                "name": entity.name,
                "entity_type": entity.entity_type,
                "scope": entity.scope,
                "tenant_id": entity.tenant_id,
                "aliases": list(entity.aliases),
            },
            ensure_ascii=False,
            sort_keys=True,
        )
        with self._lock, self._connect() as connection:
            connection.execute(
                """
                INSERT INTO entities(entity_id, tenant_id, scope, name, entity_type, record_json)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(entity_id) DO UPDATE SET
                    tenant_id = excluded.tenant_id,
                    scope = excluded.scope,
                    name = excluded.name,
                    entity_type = excluded.entity_type,
                    record_json = excluded.record_json
                """,
                (
                    str(entity.entity_id),
                    entity.tenant_id,
                    entity.scope,
                    entity.name,
                    entity.entity_type,
                    payload,
                ),
            )
            connection.commit()
        return entity

    def list_entities(
        self,
        scope: str | None = None,
        *,
        tenant_id: str | None = None,
    ) -> tuple[Entity, ...]:
        """List persisted entities, optionally filtered by tenant_id and scope."""
        clauses: list[str] = []
        params: list[Any] = []
        if tenant_id is not None:
            clauses.append("tenant_id = ?")
            params.append(tenant_id)
        if scope is not None:
            clauses.append("scope = ?")
            params.append(scope)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._lock, self._connect() as connection:
            rows = connection.execute(
                f"SELECT record_json FROM entities {where} ORDER BY name",
                params,
            ).fetchall()
        entities = []
        for row in rows:
            data = json.loads(row["record_json"])
            entities.append(
                Entity(
                    entity_id=EntityId(value=data["entity_id"]),
                    name=data["name"],
                    entity_type=data["entity_type"],
                    scope=data.get("scope", "user"),
                    tenant_id=data.get("tenant_id", "default"),
                    aliases=tuple(data.get("aliases", ())),
                )
            )
        return tuple(entities)

    def claim_idempotency_key(
        self,
        principal_id: str,
        idempotency_key: str,
        method: str,
        path: str,
        *,
        request_hash: str,
        ttl_seconds: int,
        tenant_id: str | None = None,
    ) -> dict[str, Any]:
        """Atomically claim an idempotency key or return its current state."""
        from datetime import timedelta

        from memory_engine.storage.migrations import _extract_tenant_from_principal

        resolved_tenant = (
            tenant_id
            if tenant_id is not None
            else _extract_tenant_from_principal(principal_id)
        )
        now = datetime.now(UTC)
        now_iso = now.isoformat()
        expires_iso = (now + timedelta(seconds=ttl_seconds)).isoformat()

        with self._lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute(
                    "DELETE FROM idempotency_keys WHERE expires_at <= ?",
                    (now_iso,),
                )
                row = connection.execute(
                    """
                    SELECT request_hash, status, status_code, response_json
                    FROM idempotency_keys
                    WHERE principal_id = ? AND method = ? AND path = ? AND idempotency_key = ?
                    """,
                    (principal_id, method, path, idempotency_key),
                ).fetchone()

                if row is not None:
                    connection.commit()
                    if row["status"] == "in_progress":
                        return {"state": "in_progress"}
                    if row["request_hash"] != request_hash:
                        return {"state": "mismatch"}
                    return {
                        "state": "completed",
                        "status_code": int(row["status_code"]),
                        "response_json": row["response_json"],
                    }

                connection.execute(
                    """
                    INSERT INTO idempotency_keys(
                        principal_id, tenant_id, idempotency_key, method, path,
                        request_hash, status, status_code, response_json,
                        created_at, expires_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, 'in_progress', 0, '', ?, ?)
                    """,
                    (
                        principal_id,
                        resolved_tenant,
                        idempotency_key,
                        method,
                        path,
                        request_hash,
                        now_iso,
                        expires_iso,
                    ),
                )
                connection.commit()
                return {"state": "claimed"}
            except Exception:
                connection.rollback()
                raise

    def complete_idempotency_key(
        self,
        principal_id: str,
        idempotency_key: str,
        method: str,
        path: str,
        *,
        status_code: int,
        response_json: str,
        ttl_seconds: int,
    ) -> None:
        """Mark an in-progress idempotency key completed with its cached response."""
        from datetime import timedelta

        now = datetime.now(UTC)
        expires_iso = (now + timedelta(seconds=ttl_seconds)).isoformat()
        with self._lock, self._connect() as connection:
            connection.execute(
                """
                UPDATE idempotency_keys
                SET status = 'completed',
                    status_code = ?,
                    response_json = ?,
                    expires_at = ?
                WHERE principal_id = ? AND method = ? AND path = ? AND idempotency_key = ?
                """,
                (
                    status_code,
                    response_json,
                    expires_iso,
                    principal_id,
                    method,
                    path,
                    idempotency_key,
                ),
            )
            connection.commit()

    def release_idempotency_key(
        self,
        principal_id: str,
        idempotency_key: str,
        method: str,
        path: str,
    ) -> None:
        """Remove an in-progress idempotency key on 5xx, oversized body, or failure."""
        with self._lock, self._connect() as connection:
            connection.execute(
                """
                DELETE FROM idempotency_keys
                WHERE principal_id = ? AND method = ? AND path = ? AND idempotency_key = ?
                  AND status = 'in_progress'
                """,
                (principal_id, method, path, idempotency_key),
            )
            connection.commit()

    def count_tenant_memories(self, tenant_id: str) -> int:
        """Count total canonical memories owned by a tenant."""
        with self._lock, self._connect() as connection:
            row = connection.execute(
                "SELECT COUNT(*) FROM memories WHERE tenant_id = ?",
                (tenant_id,),
            ).fetchone()
        return int(row[0]) if row else 0

    def check_and_increment_daily_quota(
        self, tenant_id: str, *, max_per_day: int
    ) -> bool:
        """Increment daily request count for tenant_id if under max_per_day."""
        if max_per_day <= 0:
            return True
        today = datetime.now(UTC).date().isoformat()
        with self._lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT request_count FROM tenant_daily_usage WHERE tenant_id = ? AND usage_date = ?",
                    (tenant_id, today),
                ).fetchone()
                current = int(row["request_count"]) if row else 0
                if current >= max_per_day:
                    connection.commit()
                    return False
                connection.execute(
                    """
                    INSERT INTO tenant_daily_usage(tenant_id, usage_date, request_count)
                    VALUES (?, ?, 1)
                    ON CONFLICT(tenant_id, usage_date) DO UPDATE SET
                        request_count = tenant_daily_usage.request_count + 1
                    """,
                    (tenant_id, today),
                )
                connection.commit()
                return True
            except Exception:
                connection.rollback()
                raise

    def erase_memory(
        self,
        memory_id: str,
        *,
        tenant_id: str,
        actor_key_id: str = "system",
        actor_tenant_id: str = "default",
        reason: str = "user_request",
    ) -> dict[str, object]:
        """Hard-erase one memory and unreferenced evidence, recording a durable tombstone."""
        from uuid import uuid4

        now_iso = datetime.now(UTC).isoformat()
        with self._lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT record_json FROM memories WHERE memory_id = ? AND tenant_id = ?",
                    (memory_id, tenant_id),
                ).fetchone()
                if row is None:
                    raise KeyError(f"Memory not found: {memory_id}")
                mem_data = json.loads(row["record_json"])
                evidence_ids = set(mem_data.get("evidence_ids", []))

                # Lineage: find memories that supersede/derive from this memory_id (IDs only)
                affected_ids: list[str] = []
                sole_derived_ids: list[str] = []
                remaining_rows = connection.execute(
                    "SELECT memory_id, record_json FROM memories WHERE tenant_id = ? AND memory_id != ?",
                    (tenant_id, memory_id),
                ).fetchall()
                for rem in remaining_rows:
                    rem_data = json.loads(rem["record_json"])
                    sups = [str(s) for s in rem_data.get("supersedes", [])]
                    if memory_id in sups:
                        affected_ids.append(rem["memory_id"])
                        if len(sups) == 1 and sups[0] == memory_id:
                            sole_derived_ids.append(rem["memory_id"])

                # Also include memories linked via Dream relationships (consolidated / reflective)
                rel_rows = connection.execute(
                    "SELECT source_memory_id, target_memory_id FROM dream_relationships WHERE source_memory_id = ? OR target_memory_id = ?",
                    (memory_id, memory_id),
                ).fetchall()
                for rr in rel_rows:
                    other = (
                        rr["target_memory_id"]
                        if rr["source_memory_id"] == memory_id
                        else rr["source_memory_id"]
                    )
                    if other != memory_id and other not in affected_ids:
                        affected_ids.append(other)

                rels_deleted = connection.execute(
                    "DELETE FROM dream_relationships WHERE source_memory_id = ? OR target_memory_id = ?",
                    (memory_id, memory_id),
                ).rowcount
                events_deleted = connection.execute(
                    "DELETE FROM domain_events WHERE memory_id = ? AND tenant_id = ?",
                    (memory_id, tenant_id),
                ).rowcount
                sync_deleted = connection.execute(
                    "DELETE FROM index_sync_jobs WHERE memory_id = ?",
                    (memory_id,),
                ).rowcount
                connection.execute(
                    "DELETE FROM memories WHERE memory_id = ? AND tenant_id = ?",
                    (memory_id, tenant_id),
                )

                still_ref_ev: set[str] = set()
                for rem in remaining_rows:
                    still_ref_ev.update(
                        json.loads(rem["record_json"]).get("evidence_ids", [])
                    )

                ev_to_delete = evidence_ids - still_ref_ev
                candidate_hashes: set[str] = set()
                evidence_deleted = 0
                for eid in ev_to_delete:
                    ev_row = connection.execute(
                        "SELECT content_hash FROM evidence_records WHERE evidence_id = ?",
                        (eid,),
                    ).fetchone()
                    if ev_row is not None:
                        candidate_hashes.add(ev_row["content_hash"])
                        connection.execute(
                            "DELETE FROM evidence_records WHERE evidence_id = ?", (eid,)
                        )
                        evidence_deleted += 1

                remaining_hashes: set[str] = set()
                for eid in still_ref_ev:
                    ev_row = connection.execute(
                        "SELECT content_hash FROM evidence_records WHERE evidence_id = ?",
                        (eid,),
                    ).fetchone()
                    if ev_row is not None:
                        remaining_hashes.add(ev_row["content_hash"])
                unreferenced_hashes = sorted(candidate_hashes - remaining_hashes)

                counts = {
                    "memories": 1,
                    "domain_events": events_deleted,
                    "dream_relationships": rels_deleted,
                    "index_sync_jobs": sync_deleted,
                    "evidence_records": evidence_deleted,
                }
                tombstone_id = f"ts_{uuid4().hex}"
                connection.execute(
                    """
                    INSERT INTO erasure_tombstones(
                        tombstone_id, scope_type, target_id, target_tenant_id,
                        actor_key_id, actor_tenant_id, erased_at, counts_json,
                        status, reason, affected_ids_json, pending_hashes_json
                    )
                    VALUES (?, 'memory', ?, ?, ?, ?, ?, ?, 'erasing', ?, ?, ?)
                    """,
                    (
                        tombstone_id,
                        memory_id,
                        tenant_id,
                        actor_key_id,
                        actor_tenant_id,
                        now_iso,
                        json.dumps(counts, sort_keys=True),
                        reason,
                        json.dumps(sorted(affected_ids)),
                        json.dumps(unreferenced_hashes),
                    ),
                )
                connection.execute(
                    """
                    INSERT INTO admin_audit_log(
                        audit_id, actor_key_id, actor_tenant_id, actor_role,
                        action, target_tenant_id, target_resource_id, occurred_at, details_json
                    )
                    VALUES (?, ?, ?, 'platform_admin', 'memory.erase', ?, ?, ?, ?)
                    """,
                    (
                        f"aud_{uuid4().hex}",
                        actor_key_id,
                        actor_tenant_id,
                        tenant_id,
                        memory_id,
                        now_iso,
                        json.dumps(
                            {
                                "tombstone_id": tombstone_id,
                                "reason": reason,
                                "counts": counts,
                                "affected_ids": sorted(affected_ids),
                            },
                            sort_keys=True,
                        ),
                    ),
                )
                connection.commit()
                return {
                    "tombstone_id": tombstone_id,
                    "status": "erasing",
                    "reason": reason,
                    "erased_at": now_iso,
                    "counts": counts,
                    "affected_memory_ids": sorted(affected_ids),
                    "sole_derived_memory_ids": sorted(sole_derived_ids),
                    "unreferenced_hashes": unreferenced_hashes,
                }
            except Exception:
                connection.rollback()
                raise

    def erase_tenant(
        self,
        tenant_id: str,
        *,
        actor_key_id: str = "system",
        actor_tenant_id: str = "default",
    ) -> dict[str, object]:
        """Hard-erase all canonical data for tenant_id and record a minimal tombstone."""
        from uuid import uuid4

        now_iso = datetime.now(UTC).isoformat()
        with self._lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                mem_rows = connection.execute(
                    "SELECT memory_id, record_json FROM memories WHERE tenant_id = ?",
                    (tenant_id,),
                ).fetchall()
                memory_ids = [r["memory_id"] for r in mem_rows]
                tenant_ev_ids: set[str] = set()
                for r in mem_rows:
                    tenant_ev_ids.update(
                        json.loads(r["record_json"]).get("evidence_ids", [])
                    )

                other_rows = connection.execute(
                    "SELECT record_json FROM memories WHERE tenant_id != ?",
                    (tenant_id,),
                ).fetchall()
                other_ev_ids: set[str] = set()
                for r in other_rows:
                    other_ev_ids.update(
                        json.loads(r["record_json"]).get("evidence_ids", [])
                    )

                rels_deleted = 0
                sync_deleted = 0
                for mid in memory_ids:
                    rels_deleted += connection.execute(
                        "DELETE FROM dream_relationships WHERE source_memory_id = ? OR target_memory_id = ?",
                        (mid, mid),
                    ).rowcount
                    sync_deleted += connection.execute(
                        "DELETE FROM index_sync_jobs WHERE memory_id = ?",
                        (mid,),
                    ).rowcount

                rels_deleted += connection.execute(
                    "DELETE FROM dream_relationships WHERE tenant_id = ?",
                    (tenant_id,),
                ).rowcount
                events_deleted = connection.execute(
                    "DELETE FROM domain_events WHERE tenant_id = ?",
                    (tenant_id,),
                ).rowcount

                evidence_deleted = 0
                for eid in tenant_ev_ids - other_ev_ids:
                    evidence_deleted += connection.execute(
                        "DELETE FROM evidence_records WHERE evidence_id = ?",
                        (eid,),
                    ).rowcount

                memories_deleted = connection.execute(
                    "DELETE FROM memories WHERE tenant_id = ?",
                    (tenant_id,),
                ).rowcount
                entities_deleted = connection.execute(
                    "DELETE FROM entities WHERE tenant_id = ?",
                    (tenant_id,),
                ).rowcount
                usage_deleted = connection.execute(
                    "DELETE FROM tenant_daily_usage WHERE tenant_id = ?",
                    (tenant_id,),
                ).rowcount
                keys_deleted = connection.execute(
                    "DELETE FROM api_keys WHERE tenant_id = ?",
                    (tenant_id,),
                ).rowcount
                idem_deleted = connection.execute(
                    "DELETE FROM idempotency_keys WHERE tenant_id = ?",
                    (tenant_id,),
                ).rowcount

                counts = {
                    "memories": memories_deleted,
                    "entities": entities_deleted,
                    "domain_events": events_deleted,
                    "dream_relationships": rels_deleted,
                    "index_sync_jobs": sync_deleted,
                    "evidence_records": evidence_deleted,
                    "tenant_daily_usage": usage_deleted,
                    "api_keys": keys_deleted,
                    "idempotency_keys": idem_deleted,
                }
                tombstone_id = f"ts_{uuid4().hex}"
                connection.execute(
                    """
                    INSERT INTO erasure_tombstones(
                        tombstone_id, scope_type, target_id, target_tenant_id,
                        actor_key_id, actor_tenant_id, erased_at, counts_json,
                        status, reason, affected_ids_json, pending_hashes_json
                    )
                    VALUES (?, 'tenant', ?, ?, ?, ?, ?, ?, 'erasing', 'user_request', '[]', '[]')
                    """,
                    (
                        tombstone_id,
                        tenant_id,
                        tenant_id,
                        actor_key_id,
                        actor_tenant_id,
                        now_iso,
                        json.dumps(counts, sort_keys=True),
                    ),
                )
                connection.execute(
                    """
                    INSERT INTO admin_audit_log(
                        audit_id, actor_key_id, actor_tenant_id, actor_role,
                        action, target_tenant_id, target_resource_id, occurred_at, details_json
                    )
                    VALUES (?, ?, ?, 'platform_admin', 'tenant.erase', ?, ?, ?, ?)
                    """,
                    (
                        f"aud_{uuid4().hex}",
                        actor_key_id,
                        actor_tenant_id,
                        tenant_id,
                        tenant_id,
                        now_iso,
                        json.dumps(
                            {"tombstone_id": tombstone_id, "counts": counts},
                            sort_keys=True,
                        ),
                    ),
                )
                connection.commit()
                return {
                    "tombstone_id": tombstone_id,
                    "status": "erasing",
                    "erased_at": now_iso,
                    "counts": counts,
                    "memory_ids": memory_ids,
                }
            except Exception:
                connection.rollback()
                raise

    def mark_erasure_completed(self, tombstone_id: str) -> None:
        """Mark a durable erasure tombstone completed and clear pending blob hashes."""
        with self._lock, self._connect() as connection:
            connection.execute(
                "UPDATE erasure_tombstones SET status = 'completed', pending_hashes_json = '[]' WHERE tombstone_id = ?",
                (tombstone_id,),
            )
            connection.commit()

    def list_unfinished_erasures(self) -> tuple[dict[str, object], ...]:
        """Return tombstones whose derived-store cleanup has not yet completed."""
        with self._lock, self._connect() as connection:
            rows = connection.execute(
                "SELECT * FROM erasure_tombstones WHERE status = 'erasing' ORDER BY erased_at ASC"
            ).fetchall()
        return tuple(
            {
                "tombstone_id": row["tombstone_id"],
                "scope_type": row["scope_type"],
                "target_id": row["target_id"],
                "target_tenant_id": row["target_tenant_id"],
                "erased_at": row["erased_at"],
                "pending_hashes": json.loads(row["pending_hashes_json"]),
            }
            for row in rows
        )

    def claim_unfinished_erasure(
        self,
        owner_id: str,
        *,
        lease_seconds: float = 60.0,
    ) -> dict[str, object] | None:
        """Atomically lease one unfinished erasure tombstone so two workers never run it."""
        from datetime import timedelta

        now = datetime.now(UTC)
        now_iso = now.isoformat()
        expires_iso = (now + timedelta(seconds=lease_seconds)).isoformat()
        with self._lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                """
                SELECT * FROM erasure_tombstones
                WHERE status = 'erasing'
                  AND (lease_expires_at IS NULL OR lease_expires_at <= ?)
                ORDER BY erased_at ASC
                LIMIT 1
                """,
                (now_iso,),
            ).fetchone()
            if row is None:
                connection.commit()
                return None
            connection.execute(
                "UPDATE erasure_tombstones SET lease_owner = ?, lease_expires_at = ? WHERE tombstone_id = ?",
                (owner_id, expires_iso, row["tombstone_id"]),
            )
            connection.commit()
            return {
                "tombstone_id": row["tombstone_id"],
                "scope_type": row["scope_type"],
                "target_id": row["target_id"],
                "target_tenant_id": row["target_tenant_id"],
                "erased_at": row["erased_at"],
                "pending_hashes": json.loads(row["pending_hashes_json"]),
                "lease_owner": owner_id,
                "lease_expires_at": expires_iso,
            }

    def claim_pending_index_sync_jobs(
        self,
        owner_id: str,
        *,
        lease_seconds: float = 60.0,
        limit: int = 50,
    ) -> tuple[dict[str, Any], ...]:
        """Atomically lease pending index_sync_jobs so two workers never claim the same row."""
        from datetime import timedelta

        now = datetime.now(UTC)
        now_iso = now.isoformat()
        expires_iso = (now + timedelta(seconds=lease_seconds)).isoformat()
        with self._lock, self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            rows = connection.execute(
                """
                SELECT memory_id, requested_version, attempts, last_error, updated_at, status
                FROM index_sync_jobs
                WHERE status = 'pending'
                  AND (lease_expires_at IS NULL OR lease_expires_at <= ?)
                ORDER BY updated_at ASC, memory_id ASC
                LIMIT ?
                """,
                (now_iso, limit),
            ).fetchall()
            claimed: list[dict[str, Any]] = []
            for r in rows:
                connection.execute(
                    "UPDATE index_sync_jobs SET lease_owner = ?, lease_expires_at = ? WHERE memory_id = ?",
                    (owner_id, expires_iso, r["memory_id"]),
                )
                d = dict(r)
                d["lease_owner"] = owner_id
                d["lease_expires_at"] = expires_iso
                claimed.append(d)
            connection.commit()
            return tuple(claimed)

    def checkpoint_wal_truncate(self) -> None:
        """Force a WAL TRUNCATE checkpoint after erasure to clear old WAL frames."""
        if self.database_path == ":memory:":
            return
        with self._lock, self._connect() as connection:
            connection.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def list_erasure_tombstones(
        self, *, tenant_id: str | None = None
    ) -> tuple[dict[str, object], ...]:
        """Return minimal non-content erasure tombstone records."""
        with self._lock, self._connect() as connection:
            if tenant_id is None:
                rows = connection.execute(
                    "SELECT * FROM erasure_tombstones ORDER BY erased_at DESC"
                ).fetchall()
            else:
                rows = connection.execute(
                    "SELECT * FROM erasure_tombstones WHERE target_tenant_id = ? ORDER BY erased_at DESC",
                    (tenant_id,),
                ).fetchall()
        return tuple(
            {
                "tombstone_id": row["tombstone_id"],
                "scope_type": row["scope_type"],
                "target_id": row["target_id"],
                "target_tenant_id": row["target_tenant_id"],
                "actor_key_id": row["actor_key_id"],
                "actor_tenant_id": row["actor_tenant_id"],
                "erased_at": row["erased_at"],
                "status": row["status"],
                "reason": row["reason"],
                "affected_memory_ids": json.loads(row["affected_ids_json"]),
                "counts": json.loads(row["counts_json"]),
            }
            for row in rows
        )

    def export_tenant_bundle(self, tenant_id: str) -> dict[str, object]:
        """Return all canonical records owned by tenant_id for portable export."""
        with self._lock, self._connect() as connection:
            mem_rows = connection.execute(
                "SELECT memory_id, record_json FROM memories WHERE tenant_id = ? ORDER BY memory_id",
                (tenant_id,),
            ).fetchall()
            memories = []
            ev_ids: set[str] = set()
            for r in mem_rows:
                data = json.loads(r["record_json"])
                data["memory_id"] = r["memory_id"]
                memories.append(data)
                ev_ids.update(data.get("evidence_ids", []))

            ent_rows = connection.execute(
                "SELECT record_json FROM entities WHERE tenant_id = ? ORDER BY name",
                (tenant_id,),
            ).fetchall()
            entities = [json.loads(r["record_json"]) for r in ent_rows]

            ev_event_rows = connection.execute(
                "SELECT record_json FROM domain_events WHERE tenant_id = ? ORDER BY rowid",
                (tenant_id,),
            ).fetchall()
            events = [json.loads(r["record_json"]) for r in ev_event_rows]

            rel_rows = connection.execute(
                "SELECT * FROM dream_relationships WHERE tenant_id = ? ORDER BY relationship_id",
                (tenant_id,),
            ).fetchall()
            relationships = [
                {
                    "relationship_id": r["relationship_id"],
                    "source_memory_id": r["source_memory_id"],
                    "target_memory_id": r["target_memory_id"],
                    "relation_type": r["relation_type"],
                    "confidence": r["confidence"],
                    "status": r["status"],
                    "reason": r["reason"],
                    "evidence_ids": json.loads(r["evidence_ids_json"]),
                    "created_at": r["created_at"],
                    "updated_at": r["updated_at"],
                }
                for r in rel_rows
            ]

            evidence = []
            for eid in sorted(ev_ids):
                er = connection.execute(
                    "SELECT evidence_id, source, content_hash, observed_at, source_uri, source_span, metadata_json FROM evidence_records WHERE evidence_id = ?",
                    (eid,),
                ).fetchone()
                if er is not None:
                    evidence.append(
                        {
                            "evidence_id": er["evidence_id"],
                            "source": er["source"],
                            "content_hash": er["content_hash"],
                            "observed_at": er["observed_at"],
                            "source_uri": er["source_uri"],
                            "source_span": er["source_span"],
                            "metadata": json.loads(er["metadata_json"]),
                        }
                    )

        return {
            "tenant_id": tenant_id,
            "exported_at": datetime.now(UTC).isoformat(),
            "memories": memories,
            "entities": entities,
            "domain_events": events,
            "dream_relationships": relationships,
            "evidence": evidence,
        }

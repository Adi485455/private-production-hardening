"""Coordinate canonical memory mutations with durable storage."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from threading import RLock
from typing import Any

from memory_engine.kernel.events import (
    MemoryDomainEvent,
    MemoryEventType,
)
from memory_engine.kernel.ids import EventId, EvidenceId, MemoryId
from memory_engine.kernel.manager import MemoryManager
from memory_engine.kernel.models import Evidence, Memory, MemoryStatus
from memory_engine.storage.canonical_repository import (
    CanonicalMemoryRepository,
    MemoryVersionConflictError,
)
from memory_engine.storage.domain_event_store import DomainEventStore
from memory_engine.storage.index_sync import IndexSynchronizer
from memory_engine.storage.sqlite_memory_repository import (
    SQLiteMemoryRepository,
)


class PersistentMemoryService:
    """Expose persistent memory operations and durable event history."""

    def __init__(
        self,
        repository: (CanonicalMemoryRepository | SQLiteMemoryRepository),
        manager: MemoryManager | None = None,
        event_store: DomainEventStore | None = None,
        index_synchronizer: IndexSynchronizer | None = None,
    ) -> None:
        self.repository = repository
        self.index_synchronizer = index_synchronizer
        self.manager = manager or MemoryManager()
        self._lock = RLock()

        self._sqlite_mode = isinstance(repository, SQLiteMemoryRepository)

        if isinstance(repository, SQLiteMemoryRepository):
            self.event_store = None
        else:
            self.event_store = event_store or DomainEventStore(repository.root)

        # Restore existing memories into in-memory manager only for non-SQLite stores.
        # In SQLite mode, SQLite is the single source of truth; keeping a full copy
        # in manager._memories creates an unbounded write-only memory leak.
        if not self._sqlite_mode:
            for memory in self.repository.list_memories():
                self.manager._memories[memory.memory_id] = memory
        from collections import OrderedDict

        self._scope_len_lock = RLock()
        self._scope_len_cache: OrderedDict[tuple[str, str], tuple[float, int]] = (
            OrderedDict()
        )
        self._scope_len_cache_max = 10_000
        self._scope_len_cache_ttl_s = 30.0

    def _invalidate_scope_len(
        self, tenant_id: str | None = None, scope: str | None = None
    ) -> None:
        with self._scope_len_lock:
            if tenant_id is None:
                self._scope_len_cache.clear()
            elif scope is None:
                for k in [k for k in self._scope_len_cache if k[0] == tenant_id]:
                    del self._scope_len_cache[k]
            else:
                self._scope_len_cache.pop((tenant_id, scope), None)

    def _sqlite_repo(self) -> SQLiteMemoryRepository:
        if not isinstance(self.repository, SQLiteMemoryRepository):
            raise RuntimeError("Operation requires SQLiteMemoryRepository")
        return self.repository

    def _file_repo(self) -> CanonicalMemoryRepository:
        if not isinstance(self.repository, CanonicalMemoryRepository):
            raise RuntimeError("Operation requires CanonicalMemoryRepository")
        return self.repository

    def _req_event_store(self) -> DomainEventStore:
        if self.event_store is None:
            raise RuntimeError("Operation requires DomainEventStore")
        return self.event_store

    def list_events(self) -> tuple[MemoryDomainEvent, ...]:
        """Return durable domain events."""
        with self._lock:
            if self._sqlite_mode:
                return self._sqlite_repo().list_events()

            return self._req_event_store().list_events()

    def list_events_for_memory(
        self,
        memory_id: MemoryId,
    ) -> tuple[MemoryDomainEvent, ...]:
        """Return durable events for a specific memory."""
        with self._lock:
            if self._sqlite_mode:
                return self._sqlite_repo().list_events_for_memory(memory_id)

            return self._req_event_store().list_events_for_memory(memory_id)

    def create(self, memory: Memory, *, evidence: Evidence | None = None) -> Memory:
        """Persist a new memory and its creation event (and optional evidence atomically)."""
        from memory_engine.formation.pii import (
            RegexPIIRedactor,
            configured_pii_redaction_enabled,
        )

        if configured_pii_redaction_enabled():
            memory = replace(memory, content=RegexPIIRedactor().redact(memory.content))

        with self._lock:
            event = self._new_event(
                memory,
                MemoryEventType.MEMORY_CREATED,
            )

            if self._sqlite_mode:
                self._sqlite_repo().create(memory, event, evidence=evidence)
            else:
                self._file_repo().create(memory)
                self._req_event_store().append(event)
                self.manager._memories[memory.memory_id] = memory
            self._scope_len_cache.pop((memory.tenant_id, memory.scope), None)

            if self.index_synchronizer is not None:
                try:
                    self.index_synchronizer.sync_memory(memory)
                except Exception:
                    # Canonical persistence has already succeeded.
                    # The durable outbox allows synchronization to be retried.
                    pass

            return memory

    def create_superseding(
        self,
        memory: Memory,
        superseded_memory_id: MemoryId,
        *,
        expected_version: int,
        evidence: Evidence | None = None,
        check_queue_depth: bool = False,
    ) -> Memory:
        """Persist a replacement and its prior-memory transition together."""
        if check_queue_depth and self._sqlite_mode:
            from memory_engine.resilience import configured_index_sync_max_queue_depth

            pending_fn = getattr(self.repository, "pending_index_sync_count", None)
            if (
                pending_fn is not None
                and pending_fn() >= configured_index_sync_max_queue_depth()
            ):
                raise RuntimeError("index_queue_full")

        from memory_engine.formation.pii import (
            RegexPIIRedactor,
            configured_pii_redaction_enabled,
        )

        if configured_pii_redaction_enabled():
            memory = replace(memory, content=RegexPIIRedactor().redact(memory.content))

        with self._lock:
            current = self.repository.get(superseded_memory_id)
            self._validate_version(current, expected_version)
            temporary = MemoryManager()
            temporary._memories[superseded_memory_id] = current
            superseded = temporary.supersede(
                superseded_memory_id,
                expected_version=expected_version,
            )
            transition_event = temporary.list_events()[-1]
            creation_event = self._new_event(memory, MemoryEventType.MEMORY_CREATED)

            atomic_writer = getattr(self.repository, "create_superseding", None)
            if atomic_writer is not None:
                atomic_writer(
                    memory,
                    creation_event,
                    superseded,
                    transition_event,
                    expected_version=expected_version,
                    evidence=evidence,
                )
            else:
                # Compatibility fallback for repositories without transactions.
                self.create(memory)
                self.supersede(superseded_memory_id, expected_version=expected_version)
                return memory

            if not self._sqlite_mode:
                self.manager._memories[memory.memory_id] = memory
                self.manager._memories[superseded_memory_id] = superseded
            if self.index_synchronizer is not None:
                for changed in (memory, superseded):
                    try:
                        self.index_synchronizer.sync_memory(changed)
                    except Exception:
                        pass
            return memory

    def get(self, memory_id: MemoryId, *, tenant_id: str | None = None) -> Memory:
        """Retrieve a canonical memory, optionally enforcing tenant_id.

        In SQLite WAL mode, reads run without holding the service write lock so
        concurrent retrievals do not serialize behind each other or behind writers.
        """
        if self._sqlite_mode:
            if tenant_id is not None:
                return self._sqlite_repo().get(memory_id, tenant_id=tenant_id)
            return self._sqlite_repo().get(memory_id)
        with self._lock:
            mem = self.repository.get(memory_id)
            if tenant_id is not None and mem.tenant_id != tenant_id:
                raise KeyError(f"Memory not found: {memory_id}")
            return mem

    def get_many(
        self,
        memory_ids: list[str] | tuple[str, ...],
        *,
        tenant_id: str | None = None,
    ) -> dict[str, Memory]:
        """Fetch multiple canonical memories in one batched SQL query when available."""
        if self._sqlite_mode:
            return self._sqlite_repo().get_many(memory_ids, tenant_id=tenant_id)
        results: dict[str, Memory] = {}
        for mid in dict.fromkeys(str(x) for x in memory_ids if x):
            try:
                mem = self.get(MemoryId(value=mid), tenant_id=tenant_id)
                if tenant_id is None or mem.tenant_id == tenant_id:
                    results[str(mem.memory_id)] = mem
            except (KeyError, ValueError):
                continue
        return results

    def list_memories(self, *, tenant_id: str | None = None) -> tuple[Memory, ...]:
        """Return canonical memories, optionally filtered by tenant_id."""
        if self._sqlite_mode:
            if tenant_id is not None:
                return self._sqlite_repo().list_memories(tenant_id=tenant_id)
            return self._sqlite_repo().list_memories()
        with self._lock:
            memories = self.repository.list_memories()
            if tenant_id is not None:
                return tuple(m for m in memories if m.tenant_id == tenant_id)
            return memories

    def list_scoped_memories(
        self,
        *,
        tenant_id: str,
        scope: str | None = None,
        status: str | None = None,
        limit: int | None = None,
    ) -> tuple[Memory, ...]:
        """Return bounded memories filtered by tenant_id, scope, and status via SQL when available."""
        if self._sqlite_mode:
            return self._sqlite_repo().list_scoped_memories(
                tenant_id=tenant_id, scope=scope, status=status, limit=limit
            )
        with self._lock:
            items = [
                m
                for m in self.repository.list_memories()
                if getattr(m, "tenant_id", "default") == tenant_id
                and (scope is None or m.scope == scope)
                and (status is None or m.status.value == status)
            ]
            if limit is not None:
                items = items[: max(1, int(limit))]
            return tuple(items)

    def sum_active_content_length(self, *, tenant_id: str, scope: str) -> int:
        """Return total character length of ACTIVE memory content for (tenant_id, scope).

        Uses a bounded (10k entries, 30s TTL) cache invalidated on mutations so
        ranking cost stays O(1) and independent of tenant memory count.
        """
        import time as _time

        key = (tenant_id, scope)
        now = _time.monotonic()
        with self._scope_len_lock:
            cached = self._scope_len_cache.get(key)
            if cached is not None and (now - cached[0]) <= self._scope_len_cache_ttl_s:
                self._scope_len_cache.move_to_end(key)
                return cached[1]
        agg_fn = getattr(self.repository, "sum_active_content_length", None)
        if self._sqlite_mode and agg_fn is not None:
            total = int(agg_fn(tenant_id=tenant_id, scope=scope))
        else:
            with self._lock:
                total = sum(
                    len(m.content)
                    for m in self.list_memories(tenant_id=tenant_id)
                    if m.scope == scope and m.status == MemoryStatus.ACTIVE
                )
        with self._scope_len_lock:
            self._scope_len_cache[key] = (now, total)
            self._scope_len_cache.move_to_end(key)
            while len(self._scope_len_cache) > self._scope_len_cache_max:
                self._scope_len_cache.popitem(last=False)
        return total

    def record_dream_relationship(
        self,
        first_memory_id: str,
        second_memory_id: str,
        *,
        relation_type: str,
        confidence: float,
        reason: str = "",
    ) -> dict[str, Any]:
        """Persist a Dream relation in canonical storage."""
        from memory_engine.formation.pii import (
            RegexPIIRedactor,
            configured_pii_redaction_enabled,
        )

        if reason and configured_pii_redaction_enabled():
            reason = RegexPIIRedactor().redact(reason)
        if not isinstance(self.repository, SQLiteMemoryRepository):
            raise RuntimeError("Canonical repository cannot store relationships")
        relationship: dict[str, Any] = self.repository.upsert_dream_relationship(
            first_memory_id,
            second_memory_id,
            relation_type=relation_type,
            confidence=confidence,
            reason=reason,
        )
        if self.index_synchronizer is not None:
            try:
                self.index_synchronizer.graph_index.upsert_memory_relationship(
                    relationship["source_memory_id"],
                    relationship["target_memory_id"],
                    relation_type=relationship["relation_type"],
                    confidence=relationship["confidence"],
                    status=relationship["status"],
                    reason=relationship["reason"],
                    evidence_ids=relationship["evidence_ids"],
                    relationship_id=relationship["relationship_id"],
                )
            except Exception:
                # SQLite remains authoritative; reconcile() retries graph links.
                pass
        return relationship

    def update(
        self,
        memory_id: MemoryId,
        *,
        expected_version: int,
        content: str | None = None,
        evidence_ids: tuple[EvidenceId, ...] | None = None,
        importance: float | None = None,
        confidence: float | None = None,
        metadata: dict[str, Any] | None = None,
        evidence: Evidence | None = None,
    ) -> Memory:
        """Update a memory and persist its domain event."""
        from memory_engine.formation.pii import (
            RegexPIIRedactor,
            configured_pii_redaction_enabled,
        )

        if content is not None and configured_pii_redaction_enabled():
            content = RegexPIIRedactor().redact(content)

        with self._lock:
            current = self.repository.get(memory_id)
            self._validate_version(current, expected_version)

            temporary = MemoryManager()
            temporary._memories[memory_id] = current

            updated = temporary.update(
                memory_id,
                expected_version=expected_version,
                content=content,
                evidence_ids=evidence_ids,
                importance=importance,
                confidence=confidence,
                metadata=metadata,
            )

            event = temporary.list_events()[-1]

            if self._sqlite_mode:
                self._sqlite_repo().update(
                    updated,
                    event,
                    expected_version=expected_version,
                    evidence=evidence,
                )
            else:
                self._file_repo().update(
                    updated,
                    expected_version=expected_version,
                )
                self._req_event_store().append(event)

            if not self._sqlite_mode:
                self.manager._memories[memory_id] = updated
            if self.index_synchronizer is not None:
                try:
                    self.index_synchronizer.sync_memory(updated)
                except Exception:
                    pass
            return updated

    def reinforce(
        self,
        memory_id: MemoryId,
        *,
        expected_version: int,
        evidence_ids: tuple[EvidenceId, ...],
        confidence: float | None = None,
        evidence: Evidence | None = None,
    ) -> Memory:
        """Attach supporting evidence and record a reinforcement event."""
        with self._lock:
            current = self.repository.get(memory_id)
            self._validate_version(current, expected_version)
            temporary = MemoryManager()
            temporary._memories[memory_id] = current
            reinforced = temporary.update(
                memory_id,
                expected_version=expected_version,
                evidence_ids=evidence_ids,
                confidence=confidence,
            )
            event = replace(
                temporary.list_events()[-1],
                event_type=MemoryEventType.MEMORY_REINFORCED,
            )
            if self._sqlite_mode:
                self._sqlite_repo().update(
                    reinforced,
                    event,
                    expected_version=expected_version,
                    evidence=evidence,
                )
            else:
                self._file_repo().update(
                    reinforced,
                    expected_version=expected_version,
                )
                self._req_event_store().append(event)
            if not self._sqlite_mode:
                self.manager._memories[memory_id] = reinforced
            if self.index_synchronizer is not None:
                try:
                    self.index_synchronizer.sync_memory(reinforced)
                except Exception:
                    pass
            return reinforced

    def supersede(
        self,
        memory_id: MemoryId,
        *,
        expected_version: int,
    ) -> Memory:
        """Supersede a memory and persist its event."""
        return self._transition(
            memory_id,
            expected_version=expected_version,
            operation="supersede",
        )

    def archive(
        self,
        memory_id: MemoryId,
        *,
        expected_version: int,
    ) -> Memory:
        """Archive a memory and persist its event."""
        return self._transition(
            memory_id,
            expected_version=expected_version,
            operation="archive",
        )

    @staticmethod
    def _retry(fn: Callable[[], Any], attempts: int = 3) -> bool:
        import logging

        for attempt in range(attempts):
            try:
                fn()
                return True
            except Exception as exc:
                logging.getLogger(__name__).debug(
                    "Retry %d/%d failed: %s", attempt + 1, attempts, type(exc).__name__
                )
        return False

    def _get_tombstone_log(self) -> Any:
        """Return TombstoneLog alongside the SQLite DB, if file-backed."""
        db_path = getattr(self.repository, "database_path", None) or getattr(
            self.repository, "db_path", None
        )
        if not db_path or str(db_path) == ":memory:":
            return None
        from pathlib import Path

        from memory_engine.storage.tombstone_log import TombstoneLog

        return TombstoneLog(Path(db_path).parent / "tombstones.jsonl")

    def erase_memory(
        self,
        memory_id: MemoryId,
        *,
        tenant_id: str,
        actor_key_id: str = "system",
        actor_tenant_id: str = "default",
        object_store: Any = None,
        reason: str = "user_request",
        cascade: bool = False,
        tombstone_log: Any = None,
    ) -> dict[str, Any]:
        """Durable audited hard-erasure of one memory across all stores."""
        repo = self._sqlite_repo()
        from uuid import uuid4

        tl = (
            tombstone_log
            if tombstone_log is not None
            else (
                None if actor_key_id == "replay-erasures" else self._get_tombstone_log()
            )
        )
        if tl is not None:
            tl.append(
                tombstone_id=f"ts_pre_{uuid4().hex}",
                scope_type="memory",
                target_id=str(memory_id),
                target_tenant_id=tenant_id,
                reason=reason,
            )
        with self._lock:
            erased_content: str | None = None
            try:
                existing = repo.get(memory_id, tenant_id=tenant_id)
                erased_content = existing.content
            except KeyError:
                pass
            result: dict[str, Any] = repo.erase_memory(
                str(memory_id),
                tenant_id=tenant_id,
                actor_key_id=actor_key_id,
                actor_tenant_id=actor_tenant_id,
                reason=reason,
            )
            self._invalidate_scope_len(tenant_id)
            self.manager._memories.pop(memory_id, None)
        if erased_content is not None:
            try:
                from memory_engine.storage.embeddings import get_embedding_service

                get_embedding_service().evict(erased_content)
            except Exception:
                pass

        pending_hashes = result.pop("unreferenced_hashes", [])
        sole_derived = list(result.get("sole_derived_memory_ids", []))
        all_ok = self._cleanup_memory_derived_stores(
            str(memory_id),
            tenant_id=tenant_id,
            pending_hashes=pending_hashes,
            object_store=object_store,
        )
        if object_store is not None:
            result["counts"]["evidence_objects"] = len(pending_hashes) if all_ok else 0

        if all_ok:
            repo.mark_erasure_completed(str(result["tombstone_id"]))
            result["status"] = "completed"
            repo.checkpoint_wal_truncate()

        cascaded_ids: list[str] = []
        if cascade and sole_derived:
            for derived_id in sole_derived:
                try:
                    self.erase_memory(
                        MemoryId(value=derived_id),
                        tenant_id=tenant_id,
                        actor_key_id=actor_key_id,
                        actor_tenant_id=actor_tenant_id,
                        object_store=object_store,
                        reason=f"cascade:{memory_id}",
                        cascade=True,
                    )
                    cascaded_ids.append(derived_id)
                except KeyError:
                    continue
        result["cascaded_memory_ids"] = cascaded_ids
        return result

    def _cleanup_memory_derived_stores(
        self,
        memory_id: str,
        *,
        tenant_id: str,
        pending_hashes: list[str],
        object_store: Any = None,
    ) -> bool:
        ok = True
        if object_store is not None:
            for content_hash in pending_hashes:

                def _del_obj(h: str = content_hash) -> Any:
                    return object_store.delete_object(h, tenant_id=tenant_id)

                if not self._retry(_del_obj):
                    ok = False
        if self.index_synchronizer is not None:
            vec = getattr(self.index_synchronizer, "vector_index", None)
            if vec is not None and hasattr(vec, "delete"):
                if not self._retry(lambda: vec.delete(memory_id)):
                    ok = False
            graph = getattr(self.index_synchronizer, "graph_index", None)
            if graph is not None and hasattr(graph, "delete_memory"):
                if not self._retry(
                    lambda: graph.delete_memory(memory_id, tenant_id=tenant_id)
                ):
                    ok = False
        return ok

    def erase_tenant(
        self,
        tenant_id: str,
        *,
        actor_key_id: str = "system",
        actor_tenant_id: str = "default",
        object_store: Any = None,
        dream_queue: Any = None,
        tombstone_log: Any = None,
    ) -> dict[str, Any]:
        """Durable audited hard-erasure of all data for tenant_id across every store."""
        repo = self._sqlite_repo()
        from uuid import uuid4

        tl = (
            tombstone_log
            if tombstone_log is not None
            else (
                None if actor_key_id == "replay-erasures" else self._get_tombstone_log()
            )
        )
        if tl is not None:
            tl.append(
                tombstone_id=f"ts_pre_{uuid4().hex}",
                scope_type="tenant",
                target_id=tenant_id,
                target_tenant_id=tenant_id,
                reason="tenant_erasure",
            )
        with self._lock:
            result: dict[str, Any] = repo.erase_tenant(
                tenant_id,
                actor_key_id=actor_key_id,
                actor_tenant_id=actor_tenant_id,
            )
            self._invalidate_scope_len(tenant_id)
            removed_ids = result.pop("memory_ids", [])
            for mid in removed_ids:
                self.manager._memories.pop(MemoryId(value=mid), None)
        try:
            from memory_engine.storage.embeddings import get_embedding_service

            get_embedding_service().clear_cache()
        except Exception:
            pass

        all_ok, objs_deleted, jobs_deleted = self._cleanup_tenant_derived_stores(
            tenant_id,
            removed_ids=removed_ids,
            object_store=object_store,
            dream_queue=dream_queue,
        )
        if object_store is not None:
            result["counts"]["evidence_objects"] = objs_deleted
        if dream_queue is not None:
            result["counts"]["dream_jobs"] = jobs_deleted

        if all_ok:
            repo.mark_erasure_completed(str(result["tombstone_id"]))
            result["status"] = "completed"
            repo.checkpoint_wal_truncate()
        return result

    def _cleanup_tenant_derived_stores(
        self,
        tenant_id: str,
        *,
        removed_ids: list[str] | tuple[str, ...] = (),
        object_store: Any = None,
        dream_queue: Any = None,
    ) -> tuple[bool, int, int]:
        ok = True
        objs_deleted = 0
        jobs_deleted = 0
        if object_store is not None:
            try:
                objs_deleted = object_store.delete_tenant(tenant_id)
            except Exception:
                ok = False
        if self.index_synchronizer is not None:
            vec = getattr(self.index_synchronizer, "vector_index", None)
            if vec is not None:
                if hasattr(vec, "delete_tenant"):
                    if not self._retry(lambda: vec.delete_tenant(tenant_id)):
                        ok = False
                else:
                    for mid in removed_ids:

                        def _del_vec(m: str = mid) -> Any:
                            return vec.delete(m)

                        if not self._retry(_del_vec):
                            ok = False
            graph = getattr(self.index_synchronizer, "graph_index", None)
            if graph is not None and hasattr(graph, "delete_tenant"):
                if not self._retry(lambda: graph.delete_tenant(tenant_id)):
                    ok = False
        if dream_queue is not None and hasattr(dream_queue, "delete_tenant_jobs"):
            try:
                jobs_deleted = dream_queue.delete_tenant_jobs(tenant_id)
            except Exception:
                ok = False
        return ok, objs_deleted, jobs_deleted

    def resume_pending_erasures(
        self,
        *,
        object_store: Any = None,
        dream_queue: Any = None,
        owner_id: str | None = None,
        lease_seconds: float = 60.0,
    ) -> int:
        """Resume unfinished erasure tombstones using atomic leases to avoid double-execution."""
        import os
        import socket

        if not self._sqlite_mode:
            return 0
        repo = self._sqlite_repo()
        worker_owner = owner_id or f"{socket.gethostname()}:{os.getpid()}"
        from memory_engine.resilience import retry_sqlite_locked

        completed = 0
        while True:
            job: dict[str, Any] | None = retry_sqlite_locked(
                lambda: repo.claim_unfinished_erasure(
                    worker_owner, lease_seconds=lease_seconds
                )
            )
            if job is None:
                break
            if job["scope_type"] == "memory":
                ok = self._cleanup_memory_derived_stores(
                    str(job["target_id"]),
                    tenant_id=str(job["target_tenant_id"]),
                    pending_hashes=[str(h) for h in job.get("pending_hashes", ())],
                    object_store=object_store,
                )
            else:
                ok, _, _ = self._cleanup_tenant_derived_stores(
                    str(job["target_tenant_id"]),
                    object_store=object_store,
                    dream_queue=dream_queue,
                )
            if ok:
                tombstone_id = str(job["tombstone_id"])

                def _mark_done(tid: str = tombstone_id) -> None:
                    repo.mark_erasure_completed(tid)

                retry_sqlite_locked(_mark_done)
                completed += 1
        if completed:
            retry_sqlite_locked(repo.checkpoint_wal_truncate)
        return completed

    def _transition(
        self,
        memory_id: MemoryId,
        *,
        expected_version: int,
        operation: str,
    ) -> Memory:
        with self._lock:
            current = self.repository.get(memory_id)
            self._validate_version(current, expected_version)

            temporary = MemoryManager()
            temporary._memories[memory_id] = current

            if operation == "supersede":
                updated = temporary.supersede(
                    memory_id,
                    expected_version=expected_version,
                )
            elif operation == "archive":
                updated = temporary.archive(
                    memory_id,
                    expected_version=expected_version,
                )
            else:
                raise ValueError(f"Unsupported operation: {operation}")

            event = temporary.list_events()[-1]

            if self._sqlite_mode:
                self._sqlite_repo().transition(
                    updated,
                    event,
                    expected_version=expected_version,
                )
            else:
                self._file_repo().update(
                    updated,
                    expected_version=expected_version,
                )
                self._req_event_store().append(event)

            if not self._sqlite_mode:
                self.manager._memories[memory_id] = updated

            if self.index_synchronizer is not None:
                try:
                    self.index_synchronizer.sync_memory(updated)
                except Exception:
                    pass
            return updated

    @staticmethod
    def _validate_version(
        current: Memory,
        expected_version: int,
    ) -> None:
        if current.version != expected_version:
            raise MemoryVersionConflictError(
                f"Expected version {expected_version}; found {current.version}"
            )

    @staticmethod
    def _new_event(
        memory: Memory,
        event_type: MemoryEventType,
    ) -> MemoryDomainEvent:
        return MemoryDomainEvent(
            event_id=EventId.new(),
            event_type=event_type,
            memory_id=memory.memory_id,
            memory_version=memory.version,
        )

"""Coordinate derived graph/vector indexes with canonical SQLite memory."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryStatus


class MemoryVectorIndex(Protocol):
    """Required interface for a vector index."""

    def upsert(self, memory: Memory) -> None: ...
    def delete(self, memory_id: str) -> None: ...


class MemoryGraphIndex(Protocol):
    """Required interface for a graph index."""

    def upsert_memory(self, memory: Memory) -> None: ...

    def expand_from_memories(
        self,
        memory_ids: list[str],
        *,
        scope: str,
        limit: int,
    ) -> list[dict[str, Any]]: ...

    def upsert_memory_relationship(
        self,
        first_memory_id: str,
        second_memory_id: str,
        *,
        relation_type: str,
        confidence: float,
        status: str = "active",
        reason: str = "",
        evidence_ids: list[str] | tuple[str, ...] = (),
        relationship_id: str | None = None,
    ) -> None: ...


class CanonicalMemorySource(Protocol):
    """Read-only interface to canonical memory records."""

    def list_memories(self) -> tuple[Memory, ...]: ...
    def get(self, memory_id: MemoryId) -> Memory: ...


class IndexSyncJobRepository(Protocol):
    """Persistence interface for synchronization jobs."""

    def list_pending_index_sync_jobs(self) -> tuple[dict[str, Any], ...]: ...

    def mark_index_sync_failure(
        self,
        memory_id: str,
        requested_version: int,
        error: str,
    ) -> None: ...

    def mark_index_sync_success(
        self,
        memory_id: str,
        requested_version: int,
    ) -> None: ...


@dataclass(frozen=True, slots=True)
class IndexSyncResult:
    """Outcome of synchronizing one memory."""

    memory_id: str
    graph_synced: bool
    vector_synced: bool
    errors: tuple[str, ...]

    @property
    def successful(self) -> bool:
        return self.graph_synced and self.vector_synced


@dataclass(frozen=True, slots=True)
class ReconciliationResult:
    """Summary of rebuilding derived indexes from canonical records."""

    total: int
    successful: int
    failed: int
    results: tuple[IndexSyncResult, ...]


class IndexSynchronizer:
    """Synchronize derived indexes while SQLite remains authoritative."""

    def __init__(
        self,
        canonical_source: CanonicalMemorySource,
        graph_index: MemoryGraphIndex,
        vector_index: MemoryVectorIndex,
        job_repository: IndexSyncJobRepository | None = None,
    ) -> None:
        self.canonical_source = canonical_source
        self.graph_index = graph_index
        self.vector_index = vector_index
        self.job_repository = job_repository

    def sync_memory(self, memory: Memory) -> IndexSyncResult:
        """Attempt both indexes and persist the outcome when configured."""
        errors: list[str] = []
        graph_synced = False
        vector_synced = False

        try:
            self.graph_index.upsert_memory(memory)
            graph_synced = True
        except Exception as exc:
            errors.append(f"graph: {type(exc).__name__}: {exc}")

        try:
            if memory.status == MemoryStatus.ACTIVE:
                self.vector_index.upsert(memory)
            else:
                self.vector_index.delete(str(memory.memory_id))
            vector_synced = True
        except Exception as exc:
            errors.append(f"vector: {type(exc).__name__}: {exc}")

        result = IndexSyncResult(
            memory_id=str(memory.memory_id),
            graph_synced=graph_synced,
            vector_synced=vector_synced,
            errors=tuple(errors),
        )

        self._record_result(memory, result)
        return result

    def _record_result(
        self,
        memory: Memory,
        result: IndexSyncResult,
    ) -> None:
        """Update the durable outbox without masking index outcomes."""
        if self.job_repository is None:
            return

        memory_id = str(memory.memory_id)

        try:
            if result.successful:
                self.job_repository.mark_index_sync_success(
                    memory_id,
                    memory.version,
                )
            else:
                self.job_repository.mark_index_sync_failure(
                    memory_id,
                    memory.version,
                    "; ".join(result.errors),
                )
        except Exception:
            # The SQLite outbox itself may be temporarily unavailable.
            # The pending job remains recoverable when its write succeeded.
            pass

    def process_pending(self) -> ReconciliationResult:
        """Retry jobs recorded in the durable outbox."""
        if self.job_repository is None:
            raise RuntimeError("A job repository is required to process pending jobs")

        list_retryable = getattr(
            self.job_repository, "list_retryable_index_sync_jobs", None
        )
        jobs = (
            list_retryable()
            if list_retryable is not None
            else self.job_repository.list_pending_index_sync_jobs()
        )
        results: list[IndexSyncResult] = []

        for job in jobs:
            memory_id = job["memory_id"]

            try:
                memory = self.canonical_source.get(MemoryId(value=memory_id))
            except KeyError:
                # Do not delete a job automatically when its canonical
                # record is missing; preserve it for investigation.
                continue

            # Always synchronize the latest canonical version.
            results.append(self.sync_memory(memory))

        successful = sum(result.successful for result in results)

        return ReconciliationResult(
            total=len(results),
            successful=successful,
            failed=len(results) - successful,
            results=tuple(results),
        )

    @staticmethod
    def _memory_signature(memory: Memory) -> tuple[int, str, str]:
        import hashlib

        return (
            int(memory.version),
            memory.status.value,
            hashlib.sha256(memory.content.encode("utf-8")).hexdigest(),
        )

    def reconcile(self, *, force_reindex: bool = False) -> ReconciliationResult:
        """Reconcile canonical memories, prune orphan derived entries, and sync Dream relationships.

        Compares each canonical memory's ``(version, status, content_sha256)``
        against both derived indexes so missing OR stale entries (content,
        redaction, status, or version drift) are repaired without re-embedding
        unchanged memories on every tick. Pass ``force_reindex=True`` to rebuild all.
        """
        memories = self.canonical_source.list_memories()
        valid_ids = {str(m.memory_id) for m in memories}

        vec_sigs_fn = getattr(self.vector_index, "list_memory_signatures", None)
        graph_sigs_fn = getattr(self.graph_index, "list_memory_signatures", None)
        list_vec_ids = getattr(self.vector_index, "list_memory_ids", None)
        list_graph_ids = getattr(self.graph_index, "list_memory_ids", None)

        vec_sigs = vec_sigs_fn() if vec_sigs_fn is not None else None
        graph_sigs = graph_sigs_fn() if graph_sigs_fn is not None else None
        vector_ids = (
            set(vec_sigs.keys())
            if vec_sigs is not None
            else (list_vec_ids() if list_vec_ids is not None else None)
        )
        graph_ids = (
            set(graph_sigs.keys())
            if graph_sigs is not None
            else (list_graph_ids() if list_graph_ids is not None else None)
        )

        if not force_reindex and vec_sigs is not None and graph_sigs is not None:
            to_sync = []
            for m in memories:
                mid = str(m.memory_id)
                expected = self._memory_signature(m)
                if vec_sigs.get(mid) != expected or graph_sigs.get(mid) != expected:
                    to_sync.append(m)
        elif not force_reindex and vector_ids is not None and graph_ids is not None:
            synced_ids = vector_ids & graph_ids
            to_sync = [m for m in memories if str(m.memory_id) not in synced_ids]
        else:
            to_sync = list(memories)

        results = [self.sync_memory(memory) for memory in to_sync]

        # Prune orphan vector entries absent from canonical SQLite
        if vector_ids is not None:
            for orphan_id in sorted(vector_ids - valid_ids):
                try:
                    self.vector_index.delete(orphan_id)
                except Exception as exc:
                    results.append(
                        IndexSyncResult(
                            memory_id=orphan_id,
                            graph_synced=True,
                            vector_synced=False,
                            errors=(
                                f"orphan vector delete: {type(exc).__name__}: {exc}",
                            ),
                        )
                    )

        # Prune orphan graph nodes absent from canonical SQLite
        del_graph_mem = getattr(self.graph_index, "delete_memory", None)
        if graph_ids is not None and del_graph_mem is not None:
            for orphan_id in sorted(graph_ids - valid_ids):
                try:
                    del_graph_mem(orphan_id)
                except Exception as exc:
                    results.append(
                        IndexSyncResult(
                            memory_id=orphan_id,
                            graph_synced=False,
                            vector_synced=True,
                            errors=(
                                f"orphan graph delete: {type(exc).__name__}: {exc}",
                            ),
                        )
                    )

        list_relationships = getattr(
            self.job_repository, "list_dream_relationships", None
        )
        if list_relationships is not None:
            for relationship in list_relationships():
                try:
                    self.graph_index.upsert_memory_relationship(
                        relationship["source_memory_id"],
                        relationship["target_memory_id"],
                        relation_type=relationship["relation_type"],
                        confidence=relationship["confidence"],
                        status=relationship["status"],
                        reason=relationship["reason"],
                        evidence_ids=relationship["evidence_ids"],
                        relationship_id=relationship["relationship_id"],
                    )
                except Exception as exc:
                    results.append(
                        IndexSyncResult(
                            memory_id=relationship["relationship_id"],
                            graph_synced=False,
                            vector_synced=True,
                            errors=(
                                f"graph relationship: {type(exc).__name__}: {exc}",
                            ),
                        )
                    )
                else:
                    results.append(
                        IndexSyncResult(
                            memory_id=relationship["relationship_id"],
                            graph_synced=True,
                            vector_synced=True,
                            errors=(),
                        )
                    )

        successful = sum(result.successful for result in results)
        return ReconciliationResult(
            total=len(results),
            successful=successful,
            failed=len(results) - successful,
            results=tuple(results),
        )

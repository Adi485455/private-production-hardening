"""Qdrant-backed semantic vector index for canonical memories."""

from __future__ import annotations

from typing import Any
from uuid import NAMESPACE_URL, uuid5

from qdrant_client import QdrantClient, models

from memory_engine.kernel.models import Memory, MemoryStatus
from memory_engine.storage.embeddings import (
    DEFAULT_EMBEDDING_DIMENSION,
    EmbeddingService,
    get_embedding_service,
)


class VectorIndex:
    """Index and retrieve memory vectors using Qdrant."""

    def __init__(
        self,
        client: QdrantClient | None = None,
        embedding_service: EmbeddingService | None = None,
        *,
        collection_name: str = "cognitive_memories",
        url: str = "http://127.0.0.1:6333",
    ) -> None:
        timeout = None
        if client is None:
            from memory_engine.resilience import configured_qdrant_timeout_seconds

            timeout = configured_qdrant_timeout_seconds()
        self.client = client or QdrantClient(url=url, timeout=timeout)
        self.embedding_service = (
            embedding_service or get_embedding_service()
        )
        self.collection_name = collection_name

        self._ensure_collection()

    def _ensure_collection(self) -> None:
        """Create the collection if it doesn't already exist."""
        if self.client.collection_exists(self.collection_name):
            return

        self.client.create_collection(
            collection_name=self.collection_name,
            vectors_config=models.VectorParams(
                size=DEFAULT_EMBEDDING_DIMENSION,
                distance=models.Distance.COSINE,
            ),
        )

        # Payload indexes accelerate tenant/scope/status filtering.
        self.client.create_payload_index(
            collection_name=self.collection_name,
            field_name="tenant_id",
            field_schema=models.PayloadSchemaType.KEYWORD,
        )
        self.client.create_payload_index(
            collection_name=self.collection_name,
            field_name="scope",
            field_schema=models.PayloadSchemaType.KEYWORD,
        )
        self.client.create_payload_index(
            collection_name=self.collection_name,
            field_name="status",
            field_schema=models.PayloadSchemaType.KEYWORD,
        )

    @staticmethod
    def _point_id(memory_id: str) -> str:
        """Convert a canonical memory ID into a stable UUID."""
        return str(uuid5(NAMESPACE_URL, f"cognitive-memory:{memory_id}"))

    def upsert(self, memory: Memory) -> None:
        """Create or replace the vector representation of a memory."""
        vector = self.embedding_service.embed(memory.content)

        payload: dict[str, Any] = {
            "memory_id": str(memory.memory_id),
            "content": memory.content,
            "memory_type": memory.memory_type.value,
            "status": memory.status.value,
            "version": memory.version,
            "tenant_id": memory.tenant_id,
            "scope": memory.scope,
            "importance": memory.importance,
            "confidence": memory.confidence,
            "evidence_ids": [
                str(evidence_id) for evidence_id in memory.evidence_ids
            ],
            "entity_ids": [
                str(entity_id) for entity_id in memory.entity_ids
            ],
            "metadata": memory.metadata,
            "created_at": memory.created_at.isoformat(),
            "updated_at": memory.updated_at.isoformat(),
        }

        self.client.upsert(
            collection_name=self.collection_name,
            points=[
                models.PointStruct(
                    id=self._point_id(str(memory.memory_id)),
                    vector=vector,
                    payload=payload,
                )
            ],
            wait=True,
        )

    def delete(self, memory_id: str) -> None:
        """Remove a memory's vector from the derived index."""
        self.client.delete(
            collection_name=self.collection_name,
            points_selector=models.PointIdsList(
                points=[self._point_id(memory_id)]
            ),
            wait=True,
        )

    def delete_tenant(self, tenant_id: str) -> None:
        """Remove all vector points belonging to tenant_id."""
        self.client.delete(
            collection_name=self.collection_name,
            points_selector=models.FilterSelector(
                filter=models.Filter(
                    must=[
                        models.FieldCondition(
                            key="tenant_id",
                            match=models.MatchValue(value=tenant_id),
                        )
                    ]
                )
            ),
            wait=True,
        )

    def list_memory_ids(self) -> set[str]:
        """Return all memory_ids currently indexed in Qdrant."""
        ids: set[str] = set()
        offset = None
        while True:
            points, next_offset = self.client.scroll(
                collection_name=self.collection_name,
                with_payload=["memory_id"],
                limit=500,
                offset=offset,
            )
            for p in points:
                mid = (p.payload or {}).get("memory_id")
                if mid:
                    ids.add(str(mid))
            if next_offset is None or not points:
                break
            offset = next_offset
        return ids

    def list_memory_signatures(self) -> dict[str, tuple[int, str, str]]:
        """Return {memory_id: (version, status, content_sha256)} for drift detection."""
        import hashlib

        sigs: dict[str, tuple[int, str, str]] = {}
        offset = None
        while True:
            points, next_offset = self.client.scroll(
                collection_name=self.collection_name,
                with_payload=["memory_id", "version", "status", "content"],
                limit=500,
                offset=offset,
            )
            for p in points:
                pl = p.payload or {}
                mid = pl.get("memory_id")
                if not mid:
                    continue
                content = str(pl.get("content") or "")
                sigs[str(mid)] = (
                    int(pl.get("version") or 0),
                    str(pl.get("status") or ""),
                    hashlib.sha256(content.encode("utf-8")).hexdigest(),
                )
            if next_offset is None or not points:
                break
            offset = next_offset
        return sigs

    def search(
        self,
        query: str,
        *,
        scope: str = "user",
        tenant_id: str = "default",
        limit: int = 10,
        include_inactive: bool = False,
        score_threshold: float | None = None,
    ) -> list[dict[str, Any]]:
        """Find semantically similar memories in the requested tenant and scope."""
        if not query.strip():
            raise ValueError("Search query cannot be empty")

        if limit < 1:
            raise ValueError("limit must be at least 1")

        filters: list[models.Condition] = [
            models.FieldCondition(
                key="tenant_id",
                match=models.MatchValue(value=tenant_id),
            ),
            models.FieldCondition(
                key="scope",
                match=models.MatchValue(value=scope),
            ),
        ]

        if not include_inactive:
            filters.append(
                models.FieldCondition(
                    key="status",
                    match=models.MatchValue(
                        value=MemoryStatus.ACTIVE.value
                    ),
                )
            )

        query_vector = self.embedding_service.embed(query)

        response = self.client.query_points(
            collection_name=self.collection_name,
            query=query_vector,
            query_filter=models.Filter(must=filters),
            limit=limit,
            with_payload=True,
            score_threshold=score_threshold,
        )

        results: list[dict[str, Any]] = []

        for point in response.points:
            payload = point.payload or {}

            results.append(
                {
                    "memory_id": payload.get("memory_id"),
                    "content": payload.get("content"),
                    "memory_type": payload.get("memory_type"),
                    "status": payload.get("status"),
                    "scope": payload.get("scope"),
                    "version": payload.get("version"),
                    "importance": payload.get("importance"),
                    "confidence": payload.get("confidence"),
                    "metadata": payload.get("metadata", {}),
                    "score": point.score,
                }
            )

        return results
"""FalkorDB-backed graph index for cognitive memories."""

from __future__ import annotations

import os
import re
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from falkordb import FalkorDB

from memory_engine.kernel.models import Entity, Memory, Relationship

_CYPHER_REL_UPPER_RE = re.compile(r"^[A-Z][A-Z0-9_]{0,47}$")
_CYPHER_REL_LOWER_RE = re.compile(r"^[a-z][a-z0-9_]{0,47}$")
_SAFE_SCOPE_RE = re.compile(r"^[A-Za-z0-9._:/-]{1,200}$")


class GraphIndex:
    """Store and query derived memory relationships in FalkorDB."""

    def __init__(
        self,
        graph: Any = None,
        *,
        host: str | None = None,
        port: int | None = None,
        graph_name: str = "cognitive_memory",
    ) -> None:
        if graph is not None:
            self.graph = graph
        else:
            from memory_engine.resilience import configured_falkordb_timeout_seconds

            timeout = configured_falkordb_timeout_seconds()
            database = FalkorDB(
                host=host or os.getenv("FALKORDB_HOST", "127.0.0.1"),
                port=port or int(os.getenv("FALKORDB_PORT", "6380")),
                password=os.getenv("FALKORDB_PASSWORD") or None,
                socket_connect_timeout=timeout,
                socket_timeout=timeout,
            )
            self.graph = database.select_graph(graph_name)

    def upsert_memory(self, memory: Memory) -> None:
        """Create or update a graph node for a canonical memory."""
        self.graph.query(
            """
            MERGE (m:Memory {memory_id: $memory_id})
            SET m.content = $content,
                m.memory_type = $memory_type,
                m.status = $status,
                m.version = $version,
                m.tenant_id = $tenant_id,
                m.scope = $scope,
                m.importance = $importance,
                m.confidence = $confidence,
                m.updated_at = $updated_at
            """,
            {
                "memory_id": str(memory.memory_id),
                "content": memory.content,
                "memory_type": memory.memory_type.value,
                "status": memory.status.value,
                "version": memory.version,
                "tenant_id": memory.tenant_id,
                "scope": memory.scope,
                "importance": memory.importance,
                "confidence": memory.confidence,
                "updated_at": memory.updated_at.isoformat(),
            },
        )
        for entity_id in memory.entity_ids:
            self.graph.query(
                """
                MERGE (e:Entity {entity_id: $entity_id, tenant_id: $tenant_id})
                WITH e
                MATCH (m:Memory {memory_id: $memory_id, tenant_id: $tenant_id})
                MERGE (m)-[:MENTIONS]->(e)
                """,
                {
                    "entity_id": str(entity_id),
                    "memory_id": str(memory.memory_id),
                    "tenant_id": memory.tenant_id,
                },
            )

    def upsert_entity(self, entity: Entity) -> None:
        """Create or update a canonical entity node."""
        self.graph.query(
            """
            MERGE (e:Entity {entity_id: $entity_id, tenant_id: $tenant_id})
            SET e.name = $name,
                e.entity_type = $entity_type,
                e.tenant_id = $tenant_id,
                e.scope = $scope,
                e.aliases = $aliases
            """,
            {
                "entity_id": str(entity.entity_id),
                "name": entity.name,
                "entity_type": entity.entity_type,
                "tenant_id": entity.tenant_id,
                "scope": entity.scope,
                "aliases": list(entity.aliases),
            },
        )

    def upsert_relationship(
        self,
        relationship: Relationship,
    ) -> None:
        """Create a typed edge between two existing entity nodes."""
        relation_type = relationship.relation_type.strip().upper()

        if not _CYPHER_REL_UPPER_RE.match(relation_type):
            raise ValueError("Invalid relationship type")

        # Relationship types are Cypher identifiers, not query parameters.
        # Validate them before interpolating into the query.
        self.graph.query(
            f"""
            MATCH (source:Entity {{entity_id: $source_id}})
            MATCH (target:Entity {{entity_id: $target_id}})
            MERGE (source)-[r:{relation_type} {{
                relationship_id: $relationship_id
            }}]->(target)
            SET r.confidence = $confidence
            """,
            {
                "source_id": str(relationship.source_entity_id),
                "target_id": str(relationship.target_entity_id),
                "relationship_id": str(relationship.relationship_id),
                "confidence": relationship.confidence,
            },
        )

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
    ) -> None:
        """Idempotently persist a Dream relationship between memories."""
        relation = relation_type.strip().lower()
        if not _CYPHER_REL_LOWER_RE.match(relation):
            raise ValueError("Invalid relationship type")
        if first_memory_id == second_memory_id:
            raise ValueError("A memory cannot relate to itself")
        if status not in {"active", "proposed"}:
            raise ValueError("Invalid relationship status")
        if not 0.0 <= confidence <= 1.0:
            raise ValueError("confidence must be between 0 and 1")

        endpoints = sorted((first_memory_id, second_memory_id))
        relationship_id = relationship_id or str(
            uuid5(
                NAMESPACE_URL,
                f"cognitive-memory:{endpoints[0]}:{endpoints[1]}:{relation}",
            )
        )
        result = self.graph.query(
            """
            MATCH (a:Memory {memory_id: $first_id})
            MATCH (b:Memory {memory_id: $second_id})
            MERGE (a)-[r:RELATED_TO {relationship_id: $relationship_id}]->(b)
            SET r.relation_type = $relation_type,
                r.confidence = $confidence,
                r.status = $status,
                r.source = 'dream_engine',
                r.reason = $reason,
                r.source_memory_ids = $source_memory_ids,
                r.evidence_ids = $evidence_ids
            RETURN r.relationship_id
            """,
            {
                "first_id": endpoints[0],
                "second_id": endpoints[1],
                "relationship_id": relationship_id,
                "relation_type": relation,
                "confidence": confidence,
                "status": status,
                "reason": reason,
                "source_memory_ids": endpoints,
                "evidence_ids": sorted(set(evidence_ids)),
            },
        )
        if not result.result_set:
            raise RuntimeError("Dream relationship endpoints are missing from FalkorDB")

    def search_related_memories(
        self,
        entity_id: str,
        *,
        scope: str = "user",
        tenant_id: str = "default",
        limit: int = 10,
    ) -> list[dict[str, Any]]:
        """Retrieve active memories linked to a specified entity."""
        if limit < 1:
            raise ValueError("limit must be at least 1")
        if not _SAFE_SCOPE_RE.match(scope) or (
            tenant_id is not None and not _SAFE_SCOPE_RE.match(tenant_id)
        ):
            raise ValueError("Invalid scope or tenant_id")

        result = self.graph.query(
            """
            MATCH (m:Memory)-[:MENTIONS]->(e:Entity {entity_id: $entity_id, tenant_id: $tenant_id})
            WHERE m.tenant_id = $tenant_id AND m.scope = $scope AND m.status = 'active'
            RETURN m.memory_id AS memory_id,
                   m.content AS content,
                   m.memory_type AS memory_type,
                   m.scope AS scope,
                   m.version AS version
            ORDER BY m.importance DESC, m.memory_id ASC
            LIMIT $limit
            """,
            {
                "entity_id": entity_id,
                "tenant_id": tenant_id,
                "scope": scope,
                "limit": limit,
            },
        )
        return [
            {
                "memory_id": row[0],
                "content": row[1],
                "memory_type": row[2],
                "scope": row[3],
                "version": row[4],
                "graph_score": 1.0,
            }
            for row in result.result_set
        ]

    def expand_from_memories(
        self,
        memory_ids: list[str],
        *,
        scope: str = "user",
        tenant_id: str | None = None,
        limit: int = 10,
    ) -> list[dict[str, Any]]:
        """Expand semantic seed memories through shared graph entities."""
        if limit < 1:
            raise ValueError("limit must be at least 1")
        if not _SAFE_SCOPE_RE.match(scope) or (
            tenant_id is not None and not _SAFE_SCOPE_RE.match(tenant_id)
        ):
            raise ValueError("Invalid scope or tenant_id")
        if not memory_ids:
            return []

        tenant_clause = (
            "AND seed.tenant_id = $tenant_id AND m.tenant_id = $tenant_id "
            if tenant_id is not None
            else ""
        )
        params_rel: dict[str, Any] = {
            "memory_ids": memory_ids,
            "scope": scope,
            "limit": limit,
        }
        if tenant_id is not None:
            params_rel["tenant_id"] = tenant_id

        result = self.graph.query(
            f"""
            MATCH (seed:Memory)-[r:RELATED_TO {{status: 'active'}}]-(m:Memory)
            WHERE seed.memory_id IN $memory_ids
              {tenant_clause}AND seed.scope = $scope AND seed.status = 'active'
              AND m.scope = $scope AND m.status = 'active'
              AND m.memory_id <> seed.memory_id
            RETURN m.memory_id AS memory_id,
                   MAX(r.confidence) AS max_conf
            ORDER BY max_conf DESC, m.importance DESC, m.memory_id ASC
            LIMIT $limit
            """,
            params_rel,
        )
        results: list[dict[str, Any]] = []
        seen: set[str] = set()
        for row in result.result_set:
            mid = row[0]
            if mid not in seen:
                seen.add(mid)
                conf = float(row[1]) if len(row) > 1 and row[1] is not None else 0.0
                results.append(
                    {"memory_id": mid, "graph_score": round(1000.0 + conf, 6)}
                )
        remaining = max(0, limit - len(results))
        if remaining:
            params_shared: dict[str, Any] = {
                "memory_ids": memory_ids,
                "scope": scope,
                "limit": remaining,
            }
            if tenant_id is not None:
                params_shared["tenant_id"] = tenant_id
            shared = self.graph.query(
                f"""
                MATCH (seed:Memory)-[:MENTIONS]->(e:Entity)<-[:MENTIONS]-(m:Memory)
                WHERE seed.memory_id IN $memory_ids
                  {tenant_clause}AND seed.scope = $scope AND seed.status = 'active'
                  AND m.scope = $scope AND m.status = 'active'
                  AND m.memory_id <> seed.memory_id
                RETURN m.memory_id AS memory_id,
                       COUNT(DISTINCT e) AS shared_count
                ORDER BY shared_count DESC, m.importance DESC, m.memory_id ASC
                LIMIT $limit
                """,
                params_shared,
            )
            for row in shared.result_set:
                mid = row[0]
                if mid not in seen:
                    seen.add(mid)
                    sc = float(row[1]) if len(row) > 1 and row[1] is not None else 1.0
                    results.append({"memory_id": mid, "graph_score": sc})
        return results[:limit]

    def delete_memory(self, memory_id: str, *, tenant_id: str | None = None) -> None:
        """Remove a memory node and its incident edges from FalkorDB."""
        if tenant_id is not None:
            self.graph.query(
                "MATCH (m:Memory {memory_id: $memory_id, tenant_id: $tenant_id}) DETACH DELETE m",
                {"memory_id": memory_id, "tenant_id": tenant_id},
            )
        else:
            self.graph.query(
                "MATCH (m:Memory {memory_id: $memory_id}) DETACH DELETE m",
                {"memory_id": memory_id},
            )

    def delete_tenant(self, tenant_id: str) -> None:
        """Remove all nodes and edges owned by tenant_id from FalkorDB."""
        if not _SAFE_SCOPE_RE.match(tenant_id):
            raise ValueError("Invalid tenant_id")
        self.graph.query(
            "MATCH (n) WHERE n.tenant_id = $tenant_id DETACH DELETE n",
            {"tenant_id": tenant_id},
        )

    def list_memory_ids(self) -> set[str]:
        """Return all memory_ids currently present in FalkorDB."""
        result = self.graph.query("MATCH (m:Memory) RETURN m.memory_id AS memory_id")
        return {str(row[0]) for row in result.result_set if row and row[0]}

    def list_memory_signatures(self) -> dict[str, tuple[int, str, str]]:
        """Return {memory_id: (version, status, content_sha256)} for drift detection."""
        import hashlib

        result = self.graph.query(
            "MATCH (m:Memory) RETURN m.memory_id, m.version, m.status, m.content"
        )
        sigs: dict[str, tuple[int, str, str]] = {}
        for row in result.result_set:
            if not row or not row[0]:
                continue
            content = str(row[3] or "")
            sigs[str(row[0])] = (
                int(row[1] or 0),
                str(row[2] or ""),
                hashlib.sha256(content.encode("utf-8")).hexdigest(),
            )
        return sigs

    def close(self) -> None:
        """Close the underlying graph connection when supported."""
        database = getattr(self.graph, "connection", None)
        if database is not None and hasattr(database, "close"):
            database.close()

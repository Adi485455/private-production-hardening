"""Embedded in-memory graph index implementing the same interface as GraphIndex."""

from __future__ import annotations

from threading import RLock
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from memory_engine.kernel.models import Entity, Memory, Relationship


class EmbeddedGraphIndex:
    """Thread-safe in-memory graph index for standalone/single-container deployments."""

    def __init__(self) -> None:
        self._lock = RLock()
        self._memories: dict[str, dict[str, Any]] = {}
        self._entities: dict[str, dict[str, Any]] = {}
        self._mentions: set[tuple[str, str]] = set()
        self._memory_relations: dict[str, dict[str, Any]] = {}
        self._entity_relations: dict[str, dict[str, Any]] = {}

    def upsert_memory(self, memory: Memory) -> None:
        with self._lock:
            mid = str(memory.memory_id)
            self._memories[mid] = {
                "memory_id": mid,
                "content": memory.content,
                "memory_type": memory.memory_type.value,
                "status": memory.status.value,
                "version": memory.version,
                "tenant_id": memory.tenant_id,
                "scope": memory.scope,
                "importance": memory.importance,
                "confidence": memory.confidence,
                "updated_at": memory.updated_at.isoformat(),
            }
            for eid in memory.entity_ids:
                eid_str = str(eid)
                ent_key = f"{memory.tenant_id}:{eid_str}"
                self._entities.setdefault(
                    ent_key,
                    {
                        "entity_id": eid_str,
                        "name": eid_str[:8],
                        "entity_type": "entity",
                        "tenant_id": memory.tenant_id,
                        "scope": memory.scope,
                        "aliases": [],
                    },
                )
                self._mentions.add((mid, ent_key))

    def upsert_entity(self, entity: Entity) -> None:
        with self._lock:
            eid = str(entity.entity_id)
            ent_key = f"{entity.tenant_id}:{eid}"
            self._entities[ent_key] = {
                "entity_id": eid,
                "name": entity.name,
                "entity_type": entity.entity_type,
                "tenant_id": entity.tenant_id,
                "scope": entity.scope,
                "aliases": list(entity.aliases),
            }

    def upsert_relationship(self, relationship: Relationship) -> None:
        with self._lock:
            rid = str(relationship.relationship_id)
            self._entity_relations[rid] = {
                "relationship_id": rid,
                "source_entity_id": str(relationship.source_entity_id),
                "target_entity_id": str(relationship.target_entity_id),
                "relation_type": relationship.relation_type.strip().upper(),
                "confidence": relationship.confidence,
            }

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
        relation = relation_type.strip().lower()
        if not relation.replace("_", "").isalnum():
            raise ValueError("Invalid relationship type")
        if first_memory_id == second_memory_id:
            raise ValueError("A memory cannot relate to itself")
        if status not in {"active", "proposed"}:
            raise ValueError("Invalid relationship status")
        if not 0.0 <= confidence <= 1.0:
            raise ValueError("confidence must be between 0 and 1")

        endpoints = sorted((first_memory_id, second_memory_id))
        rid = relationship_id or str(
            uuid5(
                NAMESPACE_URL,
                f"cognitive-memory:{endpoints[0]}:{endpoints[1]}:{relation}",
            )
        )
        with self._lock:
            self._memory_relations[rid] = {
                "relationship_id": rid,
                "first_id": endpoints[0],
                "second_id": endpoints[1],
                "relation_type": relation,
                "confidence": confidence,
                "status": status,
                "reason": reason,
                "evidence_ids": sorted(set(evidence_ids)),
            }

    def search_related_memories(
        self,
        entity_id: str,
        *,
        scope: str = "user",
        tenant_id: str = "default",
        limit: int = 10,
    ) -> list[dict[str, Any]]:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        with self._lock:
            target_key = f"{tenant_id}:{entity_id}"
            results = []
            for mid, eid in self._mentions:
                if eid != target_key:
                    continue
                mem = self._memories.get(mid)
                if mem and mem.get("tenant_id", "default") == tenant_id and mem["scope"] == scope and mem["status"] == "active":
                    results.append(mem)
                    if len(results) >= limit:
                        break
            return results

    def expand_from_memories(
        self,
        memory_ids: list[str],
        *,
        scope: str = "user",
        tenant_id: str = "default",
        limit: int = 10,
    ) -> list[dict[str, Any]]:
        if limit < 1:
            raise ValueError("limit must be at least 1")
        if not memory_ids:
            return []

        seed_set = set(memory_ids)
        related: list[str] = []
        seen: set[str] = set()

        with self._lock:
            # 1. Direct memory-to-memory relationships (Dream / JEV)
            for rel in self._memory_relations.values():
                if rel["status"] != "active":
                    continue
                a, b = rel["first_id"], rel["second_id"]
                candidate = b if a in seed_set else (a if b in seed_set else None)
                if candidate and candidate not in seed_set and candidate not in seen:
                    mem = self._memories.get(candidate)
                    if mem and mem.get("tenant_id", "default") == tenant_id and mem["scope"] == scope and mem["status"] == "active":
                        seen.add(candidate)
                        related.append(candidate)
                        if len(related) >= limit:
                            return [{"memory_id": mid} for mid in related]

            # 2. Shared entity 2-hop expansion
            seed_entities = {eid for mid, eid in self._mentions if mid in seed_set}
            for mid, eid in self._mentions:
                if eid in seed_entities and mid not in seed_set and mid not in seen:
                    mem = self._memories.get(mid)
                    if mem and mem.get("tenant_id", "default") == tenant_id and mem["scope"] == scope and mem["status"] == "active":
                        seen.add(mid)
                        related.append(mid)
                        if len(related) >= limit:
                            break

        return [{"memory_id": mid} for mid in related]

    def delete_memory(self, memory_id: str, *, tenant_id: str | None = None) -> None:
        """Remove a memory node and all incident edges."""
        with self._lock:
            mem = self._memories.get(memory_id)
            if mem is None:
                return
            if tenant_id is not None and mem.get("tenant_id", "default") != tenant_id:
                return
            del self._memories[memory_id]
            self._mentions = {(mid, eid) for (mid, eid) in self._mentions if mid != memory_id}
            self._memory_relations = {
                rid: rel
                for rid, rel in self._memory_relations.items()
                if rel["first_id"] != memory_id and rel["second_id"] != memory_id
            }

    def delete_tenant(self, tenant_id: str) -> None:
        """Remove all memories, entities, and edges owned by tenant_id."""
        with self._lock:
            removed_mids = {
                mid for mid, m in self._memories.items()
                if m.get("tenant_id", "default") == tenant_id
            }
            for mid in removed_mids:
                del self._memories[mid]
            removed_eids = {
                ekey for ekey, e in self._entities.items()
                if e.get("tenant_id", "default") == tenant_id
            }
            for ekey in removed_eids:
                del self._entities[ekey]
            self._mentions = {
                (mid, ekey) for (mid, ekey) in self._mentions
                if mid not in removed_mids and ekey not in removed_eids
            }
            self._memory_relations = {
                rid: rel
                for rid, rel in self._memory_relations.items()
                if rel["first_id"] not in removed_mids and rel["second_id"] not in removed_mids
            }

    def list_memory_ids(self) -> set[str]:
        """Return all memory_ids currently present in the embedded graph."""
        with self._lock:
            return set(self._memories.keys())

    def list_memory_signatures(self) -> dict[str, tuple[int, str, str]]:
        """Return {memory_id: (version, status, content_sha256)} for drift detection."""
        import hashlib

        with self._lock:
            return {
                mid: (
                    int(m.get("version") or 0),
                    str(m.get("status") or ""),
                    hashlib.sha256(str(m.get("content") or "").encode("utf-8")).hexdigest(),
                )
                for mid, m in self._memories.items()
            }

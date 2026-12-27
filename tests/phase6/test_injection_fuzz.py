"""Fuzz and property tests for SQL/Cypher injection safety and input bounds."""

import pytest
from fastapi.testclient import TestClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import get_evidence_registry, get_memory_service
from memory_engine.kernel.ids import EntityId, RelationshipId
from memory_engine.kernel.models import Relationship
from memory_engine.storage import (
    EvidenceRegistry,
    ObjectStore,
    PersistentMemoryService,
    SQLiteMemoryRepository,
)
from memory_engine.storage.graph_index import GraphIndex


class FakeGraph:
    def __init__(self):
        self.queries = []

    def query(self, query, params=None):
        self.queries.append((query, params or {}))
        return type("Res", (), {"result_set": []})()


MALICIOUS_INPUTS = [
    "'; DROP TABLE memories; --",
    '" OR 1=1 --',
    "}) RETURN m //",
    "REL_TYPE]->(x) DETACH DELETE x //",
    "user\x00admin",
    "scope with spaces; MATCH (n) DELETE n",
    "a" * 300,
]


@pytest.mark.parametrize("payload", MALICIOUS_INPUTS)
def test_graph_index_rejects_malicious_relation_types_and_scopes(payload):
    index = GraphIndex(graph=FakeGraph())
    rel = Relationship(
        relationship_id=RelationshipId.new(),
        source_entity_id=EntityId.new(),
        target_entity_id=EntityId.new(),
        relation_type=payload if payload.strip() else "BAD",
    )
    with pytest.raises(ValueError):
        index.upsert_relationship(rel)

    with pytest.raises(ValueError):
        index.search_related_memories(str(EntityId.new()), scope=payload)


def test_sqlite_and_api_safely_handle_sql_injection_strings_in_content_and_reject_bad_scope(
    tmp_path,
):
    root = tmp_path / "fuzz"
    repo = SQLiteMemoryRepository(root / "memories.sqlite3")
    service = PersistentMemoryService(repo)
    ev = EvidenceRegistry(
        root / "evidence", ObjectStore(root / "objects"), sqlite_repository=repo
    )
    app.dependency_overrides[get_memory_service] = lambda: service
    app.dependency_overrides[get_evidence_registry] = lambda: ev

    try:
        with TestClient(app) as client:
            # Malicious SQL string inside content is stored literally and never executed
            res = client.post(
                "/v1/memories",
                json={
                    "content": "'; DROP TABLE memories; --",
                    "source": "fuzz",
                    "scope": "user",
                },
            )
            assert res.status_code == 201
            assert len(service.list_memories()) == 1

            # Malicious scope strings are rejected with 422
            for bad_scope in MALICIOUS_INPUTS:
                bad = client.post(
                    "/v1/memories",
                    json={
                        "content": "Valid content",
                        "source": "fuzz",
                        "scope": bad_scope,
                    },
                )
                assert bad.status_code == 422
    finally:
        app.dependency_overrides.clear()

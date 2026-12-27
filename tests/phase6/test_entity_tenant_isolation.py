"""Tests for tenant-scoped EntityId derivation, SQLite rows, and Graph nodes."""

import sqlite3
from contextlib import closing

from memory_engine.api.orchestrator import MemoryOrchestrator
from memory_engine.formation.extractor import EntityExtractor
from memory_engine.storage import (
    EvidenceRegistry,
    ObjectStore,
    PersistentMemoryService,
    SQLiteMemoryRepository,
)
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.index_sync import IndexSynchronizer


def test_two_tenants_same_entity_name_have_separate_ids_rows_and_graph_nodes(tmp_path):
    ext = EntityExtractor()
    id_a = ext.deterministic_entity_id(
        "Project Orion", scope="user", tenant_id="tenant_a"
    )
    id_b = ext.deterministic_entity_id(
        "Project Orion", scope="user", tenant_id="tenant_b"
    )
    assert id_a != id_b

    root = tmp_path / "ent_mt"
    repo = SQLiteMemoryRepository(root / "memories.sqlite3")
    ev = EvidenceRegistry(
        root / "evidence", ObjectStore(root / "objects"), sqlite_repository=repo
    )
    graph = EmbeddedGraphIndex()
    sync = IndexSynchronizer(
        canonical_source=repo, graph_index=graph, vector_index=None, job_repository=repo
    )
    service = PersistentMemoryService(repo, index_synchronizer=sync)
    orch = MemoryOrchestrator(service, ev)

    r_a = orch.process(
        "Project Orion uses Python.", source="s", scope="user", tenant_id="tenant_a"
    )
    r_b = orch.process(
        "Project Orion uses Python.", source="s", scope="user", tenant_id="tenant_b"
    )
    assert r_a.memory is not None and r_b.memory is not None

    ents_a = repo.list_entities(scope="user", tenant_id="tenant_a")
    ents_b = repo.list_entities(scope="user", tenant_id="tenant_b")
    assert len(ents_a) >= 1 and len(ents_b) >= 1
    assert {str(e.entity_id) for e in ents_a}.isdisjoint(
        {str(e.entity_id) for e in ents_b}
    )

    # Graph search for tenant_a's entity returns only tenant_a's memory
    rel_a = graph.search_related_memories(str(id_a), scope="user", tenant_id="tenant_a")
    assert [m["memory_id"] for m in rel_a] == [str(r_a.memory.memory_id)]
    assert (
        graph.search_related_memories(str(id_a), scope="user", tenant_id="tenant_b")
        == []
    )

    # Legacy entity rows default to tenant_id='default'
    with closing(sqlite3.connect(root / "memories.sqlite3")) as conn:
        tenants = {
            row[0]
            for row in conn.execute(
                "SELECT DISTINCT tenant_id FROM entities"
            ).fetchall()
        }
        assert tenants == {"tenant_a", "tenant_b"}

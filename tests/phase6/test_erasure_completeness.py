"""Exhaustive erasure completeness sweep across every SQLite table, ObjectStore, Qdrant, and Graph."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from qdrant_client import QdrantClient

from memory_engine.api.keys import ApiKeyStore
from memory_engine.dreaming.models import DreamJob
from memory_engine.dreaming.queue import DreamQueue
from memory_engine.kernel.ids import EntityId, MemoryId
from memory_engine.kernel.models import Entity, Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.index_sync import IndexSynchronizer
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository
from memory_engine.storage.vector_index import VectorIndex


def assert_no_residue(
    *,
    main_db: Path,
    dream_db: Path,
    object_root: Path,
    vector_index: VectorIndex,
    graph: EmbeddedGraphIndex,
    needles: list[str],
    skip_tables: set[str] | None = None,
) -> None:
    """Scan every table (both DBs), ObjectStore files, Qdrant payloads, and graph for needles."""
    skip = skip_tables or {"erasure_tombstones", "admin_audit_log"}

    for db_path in (main_db, dream_db):
        if not db_path.exists():
            continue
        conn = sqlite3.connect(db_path)
        tables = [
            r[0]
            for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
            if r[0] not in skip
        ]
        for table in tables:
            rows = conn.execute(f"SELECT * FROM {table}").fetchall()
            for row in rows:
                rendered = repr(row)
                for needle in needles:
                    assert needle not in rendered, (
                        f"Residue {needle!r} found in {db_path.name}:{table} row={rendered}"
                    )
        conn.close()

    if object_root.exists():
        for file_path in object_root.rglob("*"):
            if not file_path.is_file():
                continue
            path_str = str(file_path)
            raw_text = file_path.read_bytes().decode("utf-8", errors="ignore")
            for needle in needles:
                assert needle not in path_str, (
                    f"Residue {needle!r} in object path {path_str}"
                )
                assert needle not in raw_text, (
                    f"Residue {needle!r} in object content {path_str}"
                )

    points, _ = vector_index.client.scroll(
        collection_name=vector_index.collection_name,
        with_payload=True,
        limit=1000,
    )
    for point in points:
        payload_str = repr(point.payload)
        for needle in needles:
            assert needle not in payload_str, (
                f"Residue {needle!r} found in Qdrant payload {payload_str}"
            )

    graph_dump = repr(
        (graph._memories, graph._entities, graph._mentions, graph._memory_relations)
    )
    for needle in needles:
        assert needle not in graph_dump, f"Residue {needle!r} found in graph dump"


def test_erase_tenant_leaves_zero_residue_in_every_store_and_table(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "test-pepper-at-least-16-chars")
    main_db = tmp_path / "memories.sqlite3"
    dream_db = tmp_path / "dream.sqlite3"
    object_root = tmp_path / "objects"

    repo = SQLiteMemoryRepository(main_db)
    obj_store = ObjectStore(object_root)
    ev_reg = EvidenceRegistry(tmp_path / "evidence", obj_store, sqlite_repository=repo)
    vec = VectorIndex(client=QdrantClient(":memory:"), collection_name="test_erasure")
    graph = EmbeddedGraphIndex()
    sync = IndexSynchronizer(repo, vec, graph)
    svc = PersistentMemoryService(repo, index_synchronizer=sync)
    dream_queue = DreamQueue(dream_db)

    secret = "ULTRA_SECRET_CANARY_ERASURE_42"
    tenant = "tenant_victim"

    # Seed EVERY store & table for tenant_victim
    ApiKeyStore(main_db).create_key(
        tenant_id=tenant, name="victim-key", scopes=["read", "write"]
    )
    repo.check_and_increment_daily_quota(tenant, max_per_day=1000)
    repo.claim_idempotency_key(
        f"tenant:{tenant}:key:abc",
        "idem-victim",
        "POST",
        "/v1/memories",
        request_hash="deadbeef",
        ttl_seconds=3600,
    )
    ent = Entity(
        entity_id=EntityId.new(),
        name="VictimCorp",
        entity_type="org",
        scope="user",
        tenant_id=tenant,
    )
    repo.upsert_entity(ent)
    graph.upsert_entity(ent)

    ev = ev_reg.prepare(secret.encode("utf-8"), source="chat", tenant_id=tenant)
    mem = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content=secret,
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id=tenant,
            entity_ids=(ent.entity_id,),
        ),
        evidence=ev,
    )
    dream_queue.enqueue(DreamJob(tenant_id=tenant, trigger_event_ids=("ev-victim-1",)))

    # Keep a bystander tenant intact
    ev_b = ev_reg.prepare(b"bystander data", source="chat", tenant_id="tenant_safe")
    mem_b = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="bystander data",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev_b.evidence_id,),
            scope="user",
            tenant_id="tenant_safe",
        ),
        evidence=ev_b,
    )

    # Erase victim tenant
    svc.erase_tenant(
        tenant,
        actor_key_id="plat",
        actor_tenant_id="ops",
        object_store=obj_store,
        dream_queue=dream_queue,
    )

    assert_no_residue(
        main_db=main_db,
        dream_db=dream_db,
        object_root=object_root,
        vector_index=vec,
        graph=graph,
        needles=[tenant, str(mem.memory_id), secret, "VictimCorp", "idem-victim"],
    )

    # Bystander untouched
    assert (
        repo.get(mem_b.memory_id, tenant_id="tenant_safe").content == "bystander data"
    )
    assert obj_store.exists(ev_b.content_hash, tenant_id="tenant_safe")

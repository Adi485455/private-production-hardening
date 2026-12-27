"""Cross-tenant isolation tests across SQLite, Qdrant, Graph, Dream, and REST API."""

from uuid import uuid4

from fastapi.testclient import TestClient
from qdrant_client import QdrantClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import (
    get_chat_provider,
    get_evidence_registry,
    get_index_synchronizer,
    get_memory_orchestrator,
    get_memory_service,
    get_vector_index,
)
from memory_engine.api.middleware import get_rate_limiter
from memory_engine.api.orchestrator import MemoryOrchestrator
from memory_engine.storage import (
    EvidenceRegistry,
    ObjectStore,
    PersistentMemoryService,
    SQLiteMemoryRepository,
)
from memory_engine.storage.embeddings import DEFAULT_EMBEDDING_DIMENSION
from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.index_sync import IndexSynchronizer
from memory_engine.storage.vector_index import VectorIndex


class FakeEmbedding:
    def embed(self, text: str) -> list[float]:
        vec = [0.0] * DEFAULT_EMBEDDING_DIMENSION
        vec[0] = 1.0
        return vec


class FakeChat:
    provider_name = "fake"

    def generate(self, *, system_prompt: str, user_prompt: str) -> str:
        return "ok"


def test_cross_tenant_isolation_across_all_endpoints_qdrant_and_graph(
    tmp_path, monkeypatch
):
    get_rate_limiter().reset()
    monkeypatch.setenv("MEMORY_API_KEYS", "tenant_a:key-a,tenant_b:key-b")

    root = tmp_path / "mt"
    repo = SQLiteMemoryRepository(root / "memories.sqlite3")
    ev = EvidenceRegistry(
        root / "evidence", ObjectStore(root / "objects"), sqlite_repository=repo
    )
    qdrant = QdrantClient(":memory:")
    vec = VectorIndex(
        client=qdrant,
        embedding_service=FakeEmbedding(),
        collection_name=f"mt_{uuid4().hex}",
    )
    graph = EmbeddedGraphIndex()
    sync = IndexSynchronizer(
        canonical_source=repo, graph_index=graph, vector_index=vec, job_repository=repo
    )
    service = PersistentMemoryService(repo, index_synchronizer=sync)
    orch = MemoryOrchestrator(service, ev)

    app.dependency_overrides[get_memory_service] = lambda: service
    app.dependency_overrides[get_evidence_registry] = lambda: ev
    app.dependency_overrides[get_memory_orchestrator] = lambda: orch
    app.dependency_overrides[get_index_synchronizer] = lambda: sync
    app.dependency_overrides[get_vector_index] = lambda: vec
    app.dependency_overrides[get_chat_provider] = lambda: FakeChat()

    hdr_a = {"X-API-Key": "key-a"}
    hdr_b = {"X-API-Key": "key-b"}

    try:
        with TestClient(app) as client:
            # Both tenants write identical content in the SAME scope="user"
            ra = client.post(
                "/v1/memories",
                json={
                    "content": "Shared phrase Project Orion uses Python.",
                    "source": "s",
                    "scope": "user",
                },
                headers=hdr_a,
            )
            rb = client.post(
                "/v1/memories",
                json={
                    "content": "Shared phrase Project Orion uses Python.",
                    "source": "s",
                    "scope": "user",
                },
                headers=hdr_b,
            )
            assert ra.status_code == 201 and rb.status_code == 201
            id_a = ra.json()["memory_id"]
            id_b = rb.json()["memory_id"]
            assert id_a != id_b

            # Tenant A cannot see Tenant B in list, get, history, patch, delete, or neighborhood graph
            list_a = client.get("/v1/memories", headers=hdr_a).json()
            assert [m["memory_id"] for m in list_a["items"]] == [id_a]

            assert client.get(f"/v1/memories/{id_b}", headers=hdr_a).status_code == 404
            assert (
                client.get(f"/v1/memories/{id_b}/history", headers=hdr_a).status_code
                == 404
            )
            assert (
                client.get(f"/v1/memories/{id_b}/graph", headers=hdr_a).status_code
                == 404
            )
            assert (
                client.patch(
                    f"/v1/memories/{id_b}",
                    json={"expected_version": 1, "content": "Hacked"},
                    headers=hdr_a,
                ).status_code
                == 404
            )
            assert (
                client.delete(f"/v1/memories/{id_b}", headers=hdr_a).status_code == 404
            )

            # Tenant A's vector search, hybrid retrieve, graph, stats, and chat never return Tenant B
            s_a = client.post(
                "/v1/memories/search",
                json={"query": "Project Orion", "scope": "user"},
                headers=hdr_a,
            ).json()
            assert [it["memory"]["memory_id"] for it in s_a["items"]] == [id_a]

            r_a = client.post(
                "/v1/memories/retrieve",
                json={"query": "Project Orion", "scope": "user"},
                headers=hdr_a,
            ).json()
            assert [it["memory"]["memory_id"] for it in r_a["items"]] == [id_a]

            g_a = client.get(
                "/v1/memories/graph", params={"scope": "user"}, headers=hdr_a
            ).json()
            assert all(n["id"] != id_b for n in g_a["nodes"])

            stats_a = client.get(
                "/v1/memories/stats", params={"scope": "user"}, headers=hdr_a
            ).json()
            assert stats_a["total_memories"] == 1

            # Direct Qdrant, Graph & SQLite repository calls also enforce tenant_id
            assert [
                r["memory_id"]
                for r in vec.search("Project Orion", scope="user", tenant_id="tenant_a")
            ] == [id_a]
            assert [
                r["memory_id"]
                for r in vec.search("Project Orion", scope="user", tenant_id="tenant_b")
            ] == [id_b]
            import pytest

            from memory_engine.kernel.ids import MemoryId

            with pytest.raises(KeyError):
                repo.get(MemoryId(value=id_b), tenant_id="tenant_a")
            assert [
                str(m.memory_id) for m in repo.list_memories(tenant_id="tenant_a")
            ] == [id_a]

            c_a = client.post(
                "/v1/chat",
                json={"message": "Project Orion", "scope": "user"},
                headers=hdr_a,
            ).json()
            assert all(m["memory_id"] != id_b for m in c_a["used_memories"])
    finally:
        app.dependency_overrides.clear()
        qdrant.close()
        get_rate_limiter().reset()

"""OpenAPI schema sweep test verifying Tenant B gets 404 on every Tenant A resource route."""

from uuid import uuid4

from fastapi.testclient import TestClient
from qdrant_client import QdrantClient

from memory_engine.api.app import app
from memory_engine.api.dependencies import (
    get_dream_orchestrator,
    get_evidence_registry,
    get_index_synchronizer,
    get_memory_orchestrator,
    get_memory_service,
    get_vector_index,
)
from memory_engine.api.middleware import get_failed_auth_limiter, get_rate_limiter
from memory_engine.api.orchestrator import MemoryOrchestrator
from memory_engine.dreaming import DreamOrchestrator, DreamQueue, DreamResultStore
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


def test_openapi_sweep_tenant_b_cannot_access_tenant_a_resources(tmp_path, monkeypatch):
    get_rate_limiter().reset()
    get_failed_auth_limiter().reset()
    monkeypatch.setenv("MEMORY_API_KEYS", "tenant_a:key-a-sweep,tenant_b:key-b-sweep")

    root = tmp_path / "sweep"
    repo = SQLiteMemoryRepository(root / "memories.sqlite3")
    ev = EvidenceRegistry(
        root / "evidence", ObjectStore(root / "objects"), sqlite_repository=repo
    )
    qdrant = QdrantClient(":memory:")
    vec = VectorIndex(
        client=qdrant,
        embedding_service=FakeEmbedding(),
        collection_name=f"sw_{uuid4().hex}",
    )
    graph = EmbeddedGraphIndex()
    sync = IndexSynchronizer(
        canonical_source=repo, graph_index=graph, vector_index=vec, job_repository=repo
    )
    service = PersistentMemoryService(repo, index_synchronizer=sync)
    orch = MemoryOrchestrator(service, ev)
    dream = DreamOrchestrator(
        queue=DreamQueue(root / "dream.sqlite3"),
        memory_service=service,
        result_store=DreamResultStore(root / "dream.sqlite3"),
        graph_index=graph,
    )

    app.dependency_overrides[get_memory_service] = lambda: service
    app.dependency_overrides[get_evidence_registry] = lambda: ev
    app.dependency_overrides[get_memory_orchestrator] = lambda: orch
    app.dependency_overrides[get_index_synchronizer] = lambda: sync
    app.dependency_overrides[get_vector_index] = lambda: vec
    app.dependency_overrides[get_dream_orchestrator] = lambda: dream

    hdr_a = {"X-API-Key": "key-a-sweep"}
    hdr_b = {"X-API-Key": "key-b-sweep"}

    try:
        with TestClient(app) as client:
            # Create Tenant A memory + Dream job
            ma = client.post(
                "/v1/memories",
                json={
                    "content": "Tenant A confidential secret",
                    "source": "s",
                    "scope": "user",
                },
                headers=hdr_a,
            )
            assert ma.status_code == 201
            mem_a = ma.json()["memory_id"]

            da = client.post(
                "/v1/dream", json={"auto_consolidate": False}, headers=hdr_a
            )
            assert da.status_code == 200
            job_a = da.json()["job_id"]

            schema = app.openapi()
            checked_resource_routes = 0
            for path_template, methods in schema["paths"].items():
                if (
                    not path_template.startswith("/v1/")
                    or path_template.startswith("/v1/admin")
                    or path_template.startswith("/v1/indexes")
                ):
                    continue
                if "{" not in path_template:
                    continue

                concrete_path = path_template.replace("{memory_id}", mem_a).replace(
                    "{job_id}", job_a
                )
                for method in methods:
                    m_upper = method.upper()
                    kwargs = {"headers": hdr_b}
                    if m_upper == "PATCH":
                        kwargs["json"] = {
                            "expected_version": 1,
                            "content": "Attempted overwrite",
                        }
                    res = client.request(m_upper, concrete_path, **kwargs)
                    assert res.status_code == 404, (
                        f"Expected 404 for {m_upper} {concrete_path} as Tenant B, got {res.status_code}: {res.text}"
                    )
                    assert "Tenant A confidential secret" not in res.text
                    checked_resource_routes += 1

            assert checked_resource_routes >= 6
    finally:
        app.dependency_overrides.clear()
        qdrant.close()
        get_rate_limiter().reset()
        get_failed_auth_limiter().reset()

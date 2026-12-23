"""Locust load test for the running Compose stack (60% retrieve, 30% ingest, 10% chat).

Usage:
    LOAD_KEYS_FILE=/tmp/load_keys.json locust -f tests/load/locustfile.py \
        --host http://127.0.0.1:8000 --headless -u 50 -r 5 -t 10m
"""

from __future__ import annotations

import json
import os
import random
from pathlib import Path
from uuid import uuid4

from locust import HttpUser, between, task

_KEYS_FILE = os.getenv("LOAD_KEYS_FILE", "")
_TENANT_KEYS: list[dict] = (
    json.loads(Path(_KEYS_FILE).read_text(encoding="utf-8"))
    if _KEYS_FILE and Path(_KEYS_FILE).exists()
    else []
)
_QUERIES = (
    "distributed systems consensus",
    "Rust async memory safety",
    "PostgreSQL indexing vacuum",
    "Kubernetes pod disruption",
    "Qdrant HNSW recall",
    "FalkorDB Cypher graph",
)


class MemoryTenantUser(HttpUser):
    wait_time = between(0.05, 0.25)

    def on_start(self) -> None:
        if _TENANT_KEYS:
            entry = random.choice(_TENANT_KEYS)
            self.api_key = entry["api_key"]
            self.tenant_id = entry["tenant_id"]
        else:
            self.api_key = os.getenv("LOAD_API_KEY", "")
            self.tenant_id = "default"
        self.headers = {"X-API-Key": self.api_key} if self.api_key else {}

    @task(6)
    def retrieve_memories(self) -> None:
        q = random.choice(_QUERIES)
        self.client.post(
            "/v1/memories/retrieve",
            json={"query": q, "scope": "user", "limit": 5},
            headers=self.headers,
            name="POST /v1/memories/retrieve",
        )

    @task(3)
    def ingest_memory(self) -> None:
        q = random.choice(_QUERIES)
        self.client.post(
            "/v1/memories",
            json={
                "content": f"[{self.tenant_id}] live {uuid4().hex[:8]}: notes on {q}",
                "source": "locust",
                "scope": "user",
            },
            headers=self.headers,
            name="POST /v1/memories",
        )

    @task(1)
    def chat_stub(self) -> None:
        q = random.choice(_QUERIES)
        with self.client.post(
            "/v1/chat",
            json={"message": f"What do I know about {q}?", "scope": "user"},
            headers=self.headers,
            name="POST /v1/chat",
            catch_response=True,
        ) as resp:
            # Stub / unconfigured LLM returns clean 503 rather than crashing
            if resp.status_code in (200, 503):
                resp.success()

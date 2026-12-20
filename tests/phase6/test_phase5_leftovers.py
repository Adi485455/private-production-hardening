"""Tests for Part A leftovers: real SIGTERM in-flight 200, supersede queue limit, erasure lease reclaim."""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_sigterm_allows_in_flight_request_to_finish_200(tmp_path: Path) -> None:
    port = _free_port()
    env = os.environ.copy()
    env["MEMORY_DATA_DIR"] = str(tmp_path / "data")
    env["MEMORY_INDEXING_ENABLED"] = "false"
    env["MEMORY_WARM_EMBEDDINGS_ON_STARTUP"] = "false"
    env["MEMORY_SHUTDOWN_GRACE_SECONDS"] = "5"
    env["MEMORY_ENABLE_TEST_SLOW_ENDPOINT"] = "1"

    # Inline runner registering a slow endpoint behind env flag
    runner = (
        "import asyncio, os, uvicorn; "
        "from memory_engine.api.app import app; "
        "\n@app.get('/__test_slow')\nasync def slow():\n    await asyncio.sleep(0.8); return {'ok': True}\n"
        f"uvicorn.run(app, host='127.0.0.1', port={port}, timeout_graceful_shutdown=5, log_level='error')"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", runner],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        ready = False
        for _ in range(100):
            if proc.poll() is not None:
                break
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/ready", timeout=1) as resp:
                    if resp.status == 200:
                        ready = True
                        break
            except Exception:
                time.sleep(0.1)
        assert ready, "uvicorn server did not become ready"

        result: dict[str, int] = {}

        def _hit_slow() -> None:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/__test_slow", timeout=5) as resp:
                result["status"] = resp.status

        t = threading.Thread(target=_hit_slow)
        t.start()
        time.sleep(0.2)  # ensure request is in-flight
        proc.send_signal(signal.SIGTERM)
        t.join(timeout=6)
        assert result.get("status") == 200
        exit_code = proc.wait(timeout=10)
        assert exit_code in (0, -signal.SIGTERM)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)


def test_supersede_respects_index_queue_depth(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("MEMORY_INDEX_SYNC_MAX_QUEUE_DEPTH", "1")
    repo = SQLiteMemoryRepository(tmp_path / "memories.sqlite3")
    svc = PersistentMemoryService(repo)
    m1 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="original memory",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="t1",
        )
    )
    m2 = Memory(
        memory_id=MemoryId.new(),
        content="replacement memory",
        memory_type=MemoryType.SEMANTIC,
        evidence_ids=(EvidenceId.new(),),
        scope="user",
        tenant_id="t1",
        supersedes=(m1.memory_id,),
    )
    with pytest.raises(RuntimeError, match="index_queue_full"):
        svc.create_superseding(m2, m1.memory_id, expected_version=1, check_queue_depth=True)


def test_erasure_reclaimed_after_lease_expiry_and_completed(tmp_path: Path) -> None:
    db_path = tmp_path / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    svc = PersistentMemoryService(repo)
    m = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="crashed worker erasure",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="t1",
        )
    )
    res = repo.erase_memory(str(m.memory_id), tenant_id="t1")
    ts_id = res["tombstone_id"]

    # Worker 1 claims erasure, then dies before completing
    c1 = repo.claim_unfinished_erasure("worker-1", lease_seconds=60.0)
    assert c1 is not None and c1["tombstone_id"] == ts_id
    # Worker 2 cannot claim while lease is valid
    assert repo.claim_unfinished_erasure("worker-2", lease_seconds=60.0) is None

    # Expire lease
    expired = (datetime.now(timezone.utc) - timedelta(seconds=10)).isoformat()
    with repo._connect() as conn:
        conn.execute(
            "UPDATE erasure_tombstones SET lease_expires_at = ? WHERE tombstone_id = ?",
            (expired, ts_id),
        )

    # Worker 2 reclaims and completes
    completed = svc.resume_pending_erasures(owner_id="worker-2", lease_seconds=60.0)
    assert completed == 1
    assert repo.list_unfinished_erasures() == ()

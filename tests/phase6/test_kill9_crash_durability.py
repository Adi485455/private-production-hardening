"""Real SIGKILL (kill -9) crash-durability test during concurrent SQLite writes."""

from __future__ import annotations

import json
import os
import signal
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

from memory_engine.storage.in_memory_graph import EmbeddedGraphIndex
from memory_engine.storage.index_sync import IndexSynchronizer
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


class _FakeVec:
    def __init__(self) -> None:
        self.items: dict[str, tuple[int, str, str]] = {}

    def upsert(self, memory) -> None:
        import hashlib

        self.items[str(memory.memory_id)] = (
            int(memory.version),
            memory.status.value,
            hashlib.sha256(memory.content.encode("utf-8")).hexdigest(),
        )

    def delete(self, memory_id: str) -> None:
        self.items.pop(memory_id, None)

    def list_memory_ids(self) -> set[str]:
        return set(self.items.keys())

    def list_memory_signatures(self) -> dict[str, tuple[int, str, str]]:
        return dict(self.items)


def test_sigkill_during_concurrent_writes_no_loss_no_duplicates(tmp_path: Path) -> None:
    db_path = tmp_path / "memories.sqlite3"
    acked_path = tmp_path / "acked.jsonl"
    obj_dir = tmp_path / "objects"
    ev_dir = tmp_path / "evidence"

    writer_script = f"""
import concurrent.futures, json, os, threading
from pathlib import Path
from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository

repo = SQLiteMemoryRepository(Path({str(db_path)!r}))
ev_reg = EvidenceRegistry(Path({str(ev_dir)!r}), ObjectStore(Path({str(obj_dir)!r})), sqlite_repository=repo)
svc = PersistentMemoryService(repo)
ack_lock = threading.Lock()
ack_f = open({str(acked_path)!r}, "a", encoding="utf-8")

def _run(wid: int) -> None:
    i = 0
    while True:
        txt = f"crash-test-w{{wid}}-{{i}}"
        ev = ev_reg.prepare(txt.encode("utf-8"), source="crash", tenant_id="t1")
        m = Memory(
            memory_id=MemoryId.new(),
            content=txt,
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev.evidence_id,),
            scope="user",
            tenant_id="t1",
        )
        svc.create(m, evidence=ev)
        with ack_lock:
            ack_f.write(json.dumps(str(m.memory_id)) + "\\n")
            ack_f.flush()
            os.fsync(ack_f.fileno())
        i += 1

with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
    futs = [pool.submit(_run, w) for w in range(4)]
    for f in futs:
        f.result()
"""
    proc = subprocess.Popen([sys.executable, "-c", writer_script])
    # Wait until at least 80 committed writes are fsynced, then SIGKILL mid-flight.
    deadline = time.monotonic() + 30.0
    while time.monotonic() < deadline:
        if acked_path.exists():
            lines = [
                ln
                for ln in acked_path.read_text(encoding="utf-8").splitlines()
                if ln.strip()
            ]
            if len(lines) >= 80:
                break
        time.sleep(0.05)
    os.kill(proc.pid, signal.SIGKILL)
    proc.wait(timeout=10)

    acked_ids = [
        json.loads(ln)
        for ln in acked_path.read_text(encoding="utf-8").splitlines()
        if ln.strip()
    ]
    assert len(acked_ids) >= 20, (
        f"Expected >=20 acked writes before SIGKILL, got {len(acked_ids)}"
    )
    assert len(acked_ids) == len(set(acked_ids)), "Duplicate acked memory_ids!"

    # Verify SQLite integrity, zero lost acked writes, zero duplicates.
    conn = sqlite3.connect(db_path)
    integrity = conn.execute("PRAGMA integrity_check").fetchone()[0]
    assert integrity == "ok", integrity
    stored_ids = [
        r[0] for r in conn.execute("SELECT memory_id FROM memories").fetchall()
    ]
    dups = conn.execute(
        "SELECT tenant_id, scope, normalized_hash, COUNT(*) FROM memories WHERE status='active' GROUP BY 1,2,3 HAVING COUNT(*) > 1"
    ).fetchall()
    conn.close()

    assert not dups, f"Duplicate active memories found: {dups}"
    missing = set(acked_ids) - set(stored_ids)
    assert not missing, f"Lost acked memories after SIGKILL: {missing}"

    # Restart repository + reconcile derived indexes cleanly.
    repo2 = SQLiteMemoryRepository(db_path)
    svc2 = PersistentMemoryService(repo2)
    vec = _FakeVec()
    graph = EmbeddedGraphIndex()
    sync = IndexSynchronizer(
        canonical_source=svc2, graph_index=graph, vector_index=vec, job_repository=repo2
    )
    sync.reconcile()
    assert set(stored_ids) == vec.list_memory_ids()
    assert set(stored_ids) == graph.list_memory_ids()

"""Concurrency tests verifying lock-free SQLite WAL reads alongside concurrent writes."""

from __future__ import annotations

import concurrent.futures
import threading
import time
from pathlib import Path

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def test_sqlite_reads_do_not_block_on_service_write_lock(tmp_path: Path) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)

    ev_a = ev_reg.prepare(b"tenant-A secret", source="test", tenant_id="tA")
    mem_a = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="tenant-A secret",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev_a.evidence_id,),
            scope="user",
            tenant_id="tA",
        ),
        evidence=ev_a,
    )
    ev_b = ev_reg.prepare(b"tenant-B secret", source="test", tenant_id="tB")
    mem_b = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="tenant-B secret",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(ev_b.evidence_id,),
            scope="user",
            tenant_id="tB",
        ),
        evidence=ev_b,
    )

    # Hold the write lock from another thread; reads MUST still complete immediately
    lock_held = threading.Event()
    release_lock = threading.Event()

    def _hold_write_lock() -> None:
        with svc._lock:
            lock_held.set()
            release_lock.wait(timeout=5.0)

    holder = threading.Thread(target=_hold_write_lock, daemon=True)
    holder.start()
    assert lock_held.wait(timeout=2.0)
    try:
        t0 = time.monotonic()
        got = svc.get(mem_a.memory_id, tenant_id="tA")
        assert got.content == "tenant-A secret"
        assert svc.sum_active_content_length(tenant_id="tA", scope="user") == len(
            "tenant-A secret"
        )
        assert len(svc.list_scoped_memories(tenant_id="tA", scope="user")) == 1
        assert (time.monotonic() - t0) < 1.0
        # Tenant isolation must still hold while lock-free
        try:
            svc.get(mem_b.memory_id, tenant_id="tA")
            raise AssertionError("Cross-tenant read must raise KeyError")
        except KeyError:
            pass
    finally:
        release_lock.set()
        holder.join(timeout=5.0)


def test_concurrent_readers_and_writer_preserve_isolation(tmp_path: Path) -> None:
    repo = SQLiteMemoryRepository(tmp_path / "m.sqlite3")
    ev_reg = EvidenceRegistry(
        tmp_path / "ev", ObjectStore(tmp_path / "obj"), sqlite_repository=repo
    )
    svc = PersistentMemoryService(repo)

    def _seed(tenant: str, text: str) -> Memory:
        ev = ev_reg.prepare(text.encode(), source="test", tenant_id=tenant)
        return svc.create(
            Memory(
                memory_id=MemoryId.new(),
                content=text,
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(ev.evidence_id,),
                scope="user",
                tenant_id=tenant,
            ),
            evidence=ev,
        )

    m_a = _seed("tA", "alpha")
    _seed("tB", "beta")

    def _read_worker(idx: int) -> int:
        for _ in range(25):
            got = svc.get(m_a.memory_id, tenant_id="tA")
            assert got.tenant_id == "tA"
            assert svc.sum_active_content_length(tenant_id="tB", scope="user") == len(
                "beta"
            )
        return 25

    def _write_worker() -> int:
        for i in range(15):
            _seed("tA", f"write-{i}")
        return 15

    with concurrent.futures.ThreadPoolExecutor(max_workers=9) as pool:
        futs = [pool.submit(_read_worker, i) for i in range(8)]
        futs.append(pool.submit(_write_worker))
        results = [f.result() for f in futs]
    assert sum(results) == 8 * 25 + 15

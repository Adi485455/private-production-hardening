"""Tests for multi-worker leases across index_sync_jobs, erasure_tombstones, and DreamQueue."""

from __future__ import annotations

import multiprocessing
from pathlib import Path

from memory_engine.dreaming.models import DreamJob
from memory_engine.dreaming.queue import DreamQueue
from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def _claim_sync_worker(
    db_path: str, owner_id: str, out_q: multiprocessing.Queue
) -> None:
    repo = SQLiteMemoryRepository(db_path)
    jobs = repo.claim_pending_index_sync_jobs(owner_id, lease_seconds=60.0)
    out_q.put([j["memory_id"] for j in jobs])


def _claim_erasure_worker(
    db_path: str, owner_id: str, out_q: multiprocessing.Queue
) -> None:
    repo = SQLiteMemoryRepository(db_path)
    job = repo.claim_unfinished_erasure(owner_id, lease_seconds=60.0)
    out_q.put(job["tombstone_id"] if job else None)


def test_two_processes_never_claim_same_sync_erasure_or_dream_job(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "memories.sqlite3"
    dream_db = tmp_path / "dream.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    from memory_engine.storage.persistent_memory_service import PersistentMemoryService

    svc = PersistentMemoryService(repo)
    m1 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="leased sync item",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="t1",
        )
    )
    # Create an unfinished erasure tombstone
    m2 = svc.create(
        Memory(
            memory_id=MemoryId.new(),
            content="leased erasure item",
            memory_type=MemoryType.SEMANTIC,
            evidence_ids=(EvidenceId.new(),),
            scope="user",
            tenant_id="t1",
        )
    )
    repo.erase_memory(str(m2.memory_id), tenant_id="t1")

    ctx = multiprocessing.get_context("spawn")
    q1, q2 = ctx.Queue(), ctx.Queue()
    p1 = ctx.Process(target=_claim_sync_worker, args=(str(db_path), "worker-1", q1))
    p2 = ctx.Process(target=_claim_sync_worker, args=(str(db_path), "worker-2", q2))
    p1.start()
    p2.start()
    p1.join(10)
    p2.join(10)
    claimed_sync = q1.get() + q2.get()
    assert claimed_sync.count(str(m1.memory_id)) == 1

    e1, e2 = ctx.Queue(), ctx.Queue()
    ep1 = ctx.Process(target=_claim_erasure_worker, args=(str(db_path), "worker-1", e1))
    ep2 = ctx.Process(target=_claim_erasure_worker, args=(str(db_path), "worker-2", e2))
    ep1.start()
    ep2.start()
    ep1.join(10)
    ep2.join(10)
    claimed_erasures = [r for r in (e1.get(), e2.get()) if r is not None]
    assert len(claimed_erasures) == 1

    # DreamQueue atomic claim
    dq = DreamQueue(dream_db)
    dq.enqueue(DreamJob(tenant_id="t1", trigger_event_ids=("d-1",)))
    from memory_engine.dreaming.engine import DreamEngine

    engine = DreamEngine()
    c1 = dq.claim_next(engine)
    c2 = dq.claim_next(engine)
    assert c1 is not None and c2 is None

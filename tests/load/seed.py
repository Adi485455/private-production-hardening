"""Fast bulk memory seeder for Phase 6 load & scale tests (10k / 100k / 1M memories).

Uses direct SQLite batched transactions (bypassing per-request HTTP overhead)
and creates one API key per tenant with skewed tenant sizes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import sqlite3
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from memory_engine.api.keys import ApiKeyStore
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository

_TOPICS = (
    "distributed systems and consensus protocols",
    "Rust async runtimes and memory safety",
    "PostgreSQL indexing and vacuum tuning",
    "Kubernetes scheduling and pod disruption budgets",
    "Python asyncio profiling and GIL contention",
    "Qdrant HNSW vector search recall tradeoffs",
    "FalkorDB Cypher graph traversals and entity links",
    "observability with Prometheus histograms and OpenTelemetry",
)


def _env_snapshot() -> dict[str, object]:
    return {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
        "timestamp_utc": datetime.now(UTC).isoformat(),
    }


def seed_database(
    data_dir: Path,
    *,
    total_memories: int = 10_000,
    tenant_count: int = 20,
    keys_out: Path | None = None,
    batch_size: int = 1000,
) -> dict[str, object]:
    t0 = time.perf_counter()
    data_dir.mkdir(parents=True, exist_ok=True)
    db_path = data_dir / "memories.sqlite3"
    repo = SQLiteMemoryRepository(db_path)
    key_store = ApiKeyStore(db_path)

    # Skewed tenant distribution (Zipf-like weights: 1/(i+1))
    weights = [1.0 / (i + 1) for i in range(tenant_count)]
    total_w = sum(weights)
    counts = [max(1, int(round(total_memories * w / total_w))) for w in weights]
    diff = total_memories - sum(counts)
    counts[0] += diff

    tenant_keys: list[dict[str, object]] = []
    now_iso = datetime.now(UTC).isoformat()
    conn = sqlite3.connect(db_path, timeout=30.0)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")  # bulk seed only
        inserted = 0
        rows: list[tuple] = []
        ev_rows: list[tuple] = []

        for t_idx, count in enumerate(counts):
            tenant_id = f"load_tenant_{t_idx:03d}"
            key_id, raw_key = key_store.create_key(
                tenant_id=tenant_id,
                name=f"load-{t_idx:03d}",
                scopes=("read", "write"),
            )
            tenant_keys.append(
                {
                    "tenant_id": tenant_id,
                    "key_id": key_id,
                    "api_key": raw_key,
                    "memories": count,
                }
            )
            for m_idx in range(count):
                mid = str(uuid4())
                eid = str(uuid4())
                topic = _TOPICS[(t_idx + m_idx) % len(_TOPICS)]
                content = f"[{tenant_id}] note {m_idx}: user works on {topic}"
                norm_hash = hashlib.sha256(content.lower().encode("utf-8")).hexdigest()
                ev_hash = hashlib.sha256(content.encode("utf-8")).hexdigest()
                record_json = json.dumps(
                    {
                        "memory_id": mid,
                        "content": content,
                        "memory_type": "semantic",
                        "status": "active",
                        "evidence_ids": [eid],
                        "created_at": now_iso,
                        "updated_at": now_iso,
                        "learned_at": now_iso,
                        "version": 1,
                        "importance": 0.6,
                        "confidence": 0.8,
                        "scope": "user",
                        "tenant_id": tenant_id,
                        "entity_ids": [],
                        "supersedes": [],
                        "metadata": {"seed": True},
                    }
                )
                ev_rows.append(
                    (
                        eid,
                        "load-seed",
                        ev_hash,
                        now_iso,
                        None,
                        None,
                        json.dumps({"tenant_id": tenant_id}),
                    )
                )
                rows.append(
                    (
                        mid,
                        1,
                        record_json,
                        "user",
                        "active",
                        norm_hash,
                        tenant_id,
                    )
                )
                if len(rows) >= batch_size:
                    conn.executemany(
                        "INSERT INTO evidence_records "
                        "(evidence_id, source, content_hash, observed_at, source_uri, source_span, metadata_json) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                        ev_rows,
                    )
                    conn.executemany(
                        "INSERT INTO memories "
                        "(memory_id, version, record_json, scope, status, normalized_hash, tenant_id) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                        rows,
                    )
                    conn.commit()
                    inserted += len(rows)
                    rows.clear()
                    ev_rows.clear()
        if rows:
            conn.executemany(
                "INSERT INTO evidence_records "
                "(evidence_id, source, content_hash, observed_at, source_uri, source_span, metadata_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                ev_rows,
            )
            conn.executemany(
                "INSERT INTO memories "
                "(memory_id, version, record_json, scope, status, normalized_hash, tenant_id) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            conn.commit()
            inserted += len(rows)
    finally:
        conn.close()
        _ = repo

    elapsed = time.perf_counter() - t0
    if keys_out is not None:
        keys_out.parent.mkdir(parents=True, exist_ok=True)
        keys_out.write_text(json.dumps(tenant_keys, indent=2), encoding="utf-8")

    return {
        "env": _env_snapshot(),
        "data_dir": str(data_dir),
        "total_memories": inserted,
        "tenant_count": tenant_count,
        "elapsed_seconds": round(elapsed, 3),
        "rows_per_second": round(inserted / max(elapsed, 1e-6), 1),
        "db_bytes": db_path.stat().st_size,
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Bulk seed Cognitive Memory Engine for load tests"
    )
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--total-memories", type=int, default=10_000)
    parser.add_argument("--tenants", type=int, default=20)
    parser.add_argument("--keys-out", type=Path, default=None)
    args = parser.parse_args()
    summary = seed_database(
        args.data_dir,
        total_memories=args.total_memories,
        tenant_count=args.tenants,
        keys_out=args.keys_out,
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()

"""Zero-extra-dependency load benchmark runner (ramp / steady / spike / smoke / soak).

Supports:
  - Embedded mode (in-process TestClient + real SQLite + real API middleware) for
    local profiling and fast CI PR smoke gates.
  - HTTP mode (`--url http://127.0.0.1:8000 --keys-file ...`) for live Compose stacks.

Captures environment metadata, per-endpoint p50/p95/p99, throughput, error rate,
RSS, open FDs, thread count, SQLite WAL size, and index-sync queue depth.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import platform
import random
import resource
import subprocess
import sys
import tempfile
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

_QUERIES = (
    "distributed systems consensus",
    "Rust async memory safety",
    "PostgreSQL indexing vacuum",
    "Kubernetes pod disruption",
    "Qdrant HNSW recall",
    "FalkorDB Cypher graph",
)


def _git_sha() -> str:
    try:
        return subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], text=True).strip()
    except Exception:
        return "unknown"


def _rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS reports bytes, Linux reports KiB
    if sys.platform == "darwin":
        return round(usage / (1024 * 1024), 2)
    return round(usage / 1024, 2)


def _open_fds() -> int:
    try:
        return len(os.listdir("/dev/fd"))
    except Exception:
        return -1


def _percentile(samples: list[float], p: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    idx = min(len(ordered) - 1, int(round((p / 100.0) * (len(ordered) - 1))))
    return round(ordered[idx], 2)


def _wal_bytes(data_dir: Path | None) -> int:
    if data_dir is None:
        return 0
    wal = data_dir / "memories.sqlite3-wal"
    return wal.stat().st_size if wal.exists() else 0


def _index_queue_depth(data_dir: Path | None) -> int:
    if data_dir is None:
        return 0
    db = data_dir / "memories.sqlite3"
    if not db.exists():
        return 0
    import sqlite3

    conn = sqlite3.connect(db, timeout=5.0)
    try:
        row = conn.execute(
            "SELECT COUNT(*) FROM index_sync_jobs WHERE status IN ('pending', 'retry')"
        ).fetchone()
        return int(row[0]) if row else 0
    except Exception:
        return 0
    finally:
        conn.close()


def _sample_resources(data_dir: Path | None) -> dict[str, object]:
    return {
        "ts": datetime.now(timezone.utc).isoformat(),
        "rss_mb": _rss_mb(),
        "open_fds": _open_fds(),
        "threads": threading.active_count(),
        "wal_bytes": _wal_bytes(data_dir),
        "index_queue_depth": _index_queue_depth(data_dir),
    }


def run_benchmark(
    *,
    mode: str = "steady",
    duration_seconds: float = 15.0,
    workers: int = 8,
    seed_memories: int = 10_000,
    tenants: int = 20,
    url: str | None = None,
    keys_file: Path | None = None,
    max_error_rate: float | None = None,
    max_p95_ms: float | None = None,
    min_endpoint_success_rate: float = 0.99,
    enable_indexing: bool = False,
    stub_chat: bool = False,
    unique_queries: bool = False,
) -> dict[str, object]:
    tmp_ctx = tempfile.TemporaryDirectory() if url is None else None
    data_dir: Path | None = None
    tenant_keys: list[dict] = []
    client = None
    saved_env: dict[str, str | None] = {}
    emb_service = None

    try:
        if url is None:
            from tests.load.seed import seed_database

            assert tmp_ctx is not None
            data_dir = Path(tmp_ctx.name) / "data"
            keys_path = Path(tmp_ctx.name) / "keys.json"
            seed_info = seed_database(
                data_dir,
                total_memories=seed_memories,
                tenant_count=tenants,
                keys_out=keys_path,
            )
            tenant_keys = json.loads(keys_path.read_text(encoding="utf-8"))
            for k, v in {
                "MEMORY_DATA_DIR": str(data_dir),
                "MEMORY_ENV": "development",
                "MEMORY_INDEXING_ENABLED": "true" if enable_indexing else "false",
                "MEMORY_INDEX_BACKEND": "embedded",
                "MEMORY_WARM_EMBEDDINGS_ON_STARTUP": "false",
                "MEMORY_RATE_LIMIT_REQUESTS": "100000",
                "MEMORY_TENANT_DAILY_REQUEST_QUOTA": "1000000",
                "MEMORY_TENANT_MAX_MEMORIES": "1000000",
            }.items():
                saved_env[k] = os.environ.get(k)
                os.environ[k] = v

            from fastapi.testclient import TestClient
            from memory_engine.api.app import app
            from memory_engine.api.dependencies import (
                get_chat_provider,
                get_evidence_registry,
                get_index_synchronizer,
                get_memory_service,
                get_vector_index,
            )
            from memory_engine.storage.embeddings import get_embedding_service
            from memory_engine.storage.evidence_registry import EvidenceRegistry
            from memory_engine.storage.object_store import ObjectStore
            from memory_engine.storage.persistent_memory_service import PersistentMemoryService
            from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository

            repo = SQLiteMemoryRepository(data_dir / "memories.sqlite3")
            ev = EvidenceRegistry(data_dir / "evidence", ObjectStore(data_dir / "objects"), sqlite_repository=repo)
            svc = PersistentMemoryService(repo)
            if not enable_indexing:
                app.dependency_overrides[get_memory_service] = lambda: svc
                app.dependency_overrides[get_evidence_registry] = lambda: ev
            if enable_indexing:
                from memory_engine.api.dependencies import get_dream_orchestrator

                get_memory_service.cache_clear()
                get_evidence_registry.cache_clear()
                get_dream_orchestrator.cache_clear()
                os.environ.setdefault("HF_HUB_OFFLINE", "1")
                emb_service = get_embedding_service()
                emb_service.clear_cache()
                real_svc = get_memory_service()
                sync = real_svc.index_synchronizer
                # Index a bounded slice of seeded memories with real embeddings
                for mem in repo.list_memories()[: min(100, seed_memories)]:
                    sync.vector_index.upsert(mem)
                    sync.graph_index.upsert_memory(mem)
                app.dependency_overrides[get_memory_service] = lambda: real_svc
                app.dependency_overrides[get_index_synchronizer] = lambda: sync
                app.dependency_overrides[get_vector_index] = lambda: sync.vector_index
            if stub_chat:
                class _StubChatProvider:
                    provider_name = "stub"

                    def generate(self, *, system_prompt: str, user_prompt: str) -> str:
                        return "stub-answer"

                app.dependency_overrides[get_chat_provider] = lambda: _StubChatProvider()
            client = TestClient(app)
        else:
            seed_info = {"mode": "external_url", "url": url}
            if keys_file and keys_file.exists():
                tenant_keys = json.loads(keys_file.read_text(encoding="utf-8"))

        import httpx

        http_client = None if client is not None else httpx.Client(base_url=url, timeout=15.0)
        latencies: dict[str, list[float]] = defaultdict(list)
        errors: dict[str, int] = defaultdict(int)
        status_codes: dict[str, int] = defaultdict(int)
        sample_error: dict[str, object] | None = None
        retrieval_modes: dict[str, int] = defaultdict(int)
        total_requests = 0
        total_errors = 0
        lock = threading.Lock()
        resource_samples: list[dict[str, object]] = [_sample_resources(data_dir)]

        def _do_one(rng: random.Random) -> None:
            nonlocal total_requests, total_errors
            entry = rng.choice(tenant_keys) if tenant_keys else {"api_key": "", "tenant_id": "default"}
            headers = {"X-API-Key": entry["api_key"]} if entry.get("api_key") else {}
            base_q = rng.choice(_QUERIES)
            q = f"{base_q} #{uuid4().hex[:8]}" if unique_queries else base_q
            roll = rng.random()
            if roll < 0.60:
                endpoint = "POST /v1/memories/retrieve"
                payload = {"query": q, "scope": "user", "limit": 5}
                path = "/v1/memories/retrieve"
            elif roll < 0.90:
                endpoint = "POST /v1/memories"
                payload = {
                    "content": f"[{entry['tenant_id']}] load {uuid4().hex[:10]}: {q}",
                    "source": "load-runner",
                    "scope": "user",
                }
                path = "/v1/memories"
            else:
                endpoint = "POST /v1/chat"
                payload = {"message": f"Summarize {q}", "scope": "user"}
                path = "/v1/chat"

            t_start = time.perf_counter()
            ok = False
            mode_seen: str | None = None
            code_key = "exc"
            err_body: str | None = None
            try:
                if client is not None:
                    resp = client.post(path, json=payload, headers=headers)
                else:
                    assert http_client is not None
                    resp = http_client.post(path, json=payload, headers=headers)
                code_key = str(resp.status_code)
                if endpoint == "POST /v1/chat" and not stub_chat and resp.status_code == 503:
                    ok = True
                else:
                    ok = resp.status_code in (200, 201)
                if not ok:
                    err_body = resp.text[:240]
                if endpoint == "POST /v1/memories/retrieve" and resp.status_code == 200:
                    try:
                        mode_seen = str(resp.json().get("retrieval_mode", "unknown"))
                    except Exception:
                        mode_seen = "unknown"
            except Exception as exc:
                ok = False
                code_key = f"exc:{type(exc).__name__}"
                err_body = str(exc)[:240]
            elapsed_ms = (time.perf_counter() - t_start) * 1000.0
            with lock:
                latencies[endpoint].append(elapsed_ms)
                total_requests += 1
                status_codes[code_key] += 1
                if mode_seen is not None:
                    retrieval_modes[mode_seen] += 1
                if not ok:
                    errors[endpoint] += 1
                    total_errors += 1
                    if sample_error is None:
                        sample_error = {"endpoint": endpoint, "status": code_key, "body": err_body}

        start_time = time.monotonic()
        end_time = start_time + duration_seconds
        stop_sampler = threading.Event()

        def _sampler() -> None:
            interval = max(1.0, min(10.0, duration_seconds / 6.0))
            while not stop_sampler.wait(interval):
                resource_samples.append(_sample_resources(data_dir))

        sampler_t = threading.Thread(target=_sampler, daemon=True)
        sampler_t.start()

        def _worker(worker_id: int) -> None:
            rng = random.Random(1000 + worker_id)
            while time.monotonic() < end_time:
                if mode == "ramp":
                    progress = (time.monotonic() - start_time) / max(duration_seconds, 1.0)
                    if worker_id >= max(1, int(round(workers * max(0.2, progress)))):
                        time.sleep(0.05)
                        continue
                elif mode == "spike":
                    elapsed = time.monotonic() - start_time
                    in_spike = (0.35 * duration_seconds) <= elapsed <= (0.65 * duration_seconds)
                    if not in_spike and worker_id >= max(1, workers // 4):
                        time.sleep(0.05)
                        continue
                _do_one(rng)

        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [pool.submit(_worker, i) for i in range(workers)]
            for f in futs:
                f.result()

        stop_sampler.set()
        sampler_t.join(timeout=5)
        resource_samples.append(_sample_resources(data_dir))
        if http_client is not None:
            http_client.close()

        actual_duration = max(time.monotonic() - start_time, 1e-6)
        per_endpoint: dict[str, dict[str, object]] = {}
        all_samples: list[float] = []
        for ep, s in sorted(latencies.items()):
            all_samples.extend(s)
            err_cnt = errors.get(ep, 0)
            succ_rate = (len(s) - err_cnt) / max(len(s), 1)
            per_endpoint[ep] = {
                "count": len(s),
                "errors": err_cnt,
                "success_rate": round(succ_rate, 5),
                "p50_ms": _percentile(s, 50),
                "p95_ms": _percentile(s, 95),
                "p99_ms": _percentile(s, 99),
            }

        cache_info: dict[str, object] = {}
        if emb_service is not None:
            cs = emb_service.cache_stats()
            total_c = cs["hits"] + cs["misses"]
            cache_info = {**cs, "hit_rate": round(cs["hits"] / max(total_c, 1), 4)}

        error_rate = total_errors / max(total_requests, 1)
        overall_p95 = _percentile(all_samples, 95)
        result = {
            "env": {
                "git_sha": _git_sha(),
                "python": platform.python_version(),
                "platform": platform.platform(),
                "cpu_count": os.cpu_count(),
                "timestamp_utc": datetime.now(timezone.utc).isoformat(),
                "execution": "embedded" if url is None else "http",
                "indexing_enabled": enable_indexing,
                "stub_chat": stub_chat,
                "unique_queries": unique_queries,
            },
            "config": {
                "mode": mode,
                "duration_seconds": duration_seconds,
                "workers": workers,
                "seed_memories": seed_memories,
                "tenants": tenants,
            },
            "seed": seed_info,
            "summary": {
                "total_requests": total_requests,
                "total_errors": total_errors,
                "error_rate": round(error_rate, 5),
                "throughput_rps": round(total_requests / actual_duration, 2),
                "overall_p50_ms": _percentile(all_samples, 50),
                "overall_p95_ms": overall_p95,
                "overall_p99_ms": _percentile(all_samples, 99),
            },
            "retrieval_modes": dict(retrieval_modes),
            "status_codes": dict(status_codes),
            "sample_error": sample_error,
            "embedding_cache": cache_info,
            "endpoints": per_endpoint,
            "resources": resource_samples,
        }

        if max_error_rate is not None and error_rate > max_error_rate:
            raise AssertionError(
                f"Error rate {error_rate:.4f} exceeded threshold {max_error_rate:.4f} "
                f"(status_codes={dict(status_codes)}, sample_error={sample_error})"
            )
        if max_p95_ms is not None and overall_p95 > max_p95_ms:
            raise AssertionError(f"Overall p95 {overall_p95:.2f}ms exceeded threshold {max_p95_ms:.2f}ms")
        for ep, stats in per_endpoint.items():
            if float(stats["success_rate"]) < min_endpoint_success_rate:
                raise AssertionError(
                    f"Endpoint {ep} success rate {stats['success_rate']:.4f} "
                    f"below minimum {min_endpoint_success_rate:.4f} "
                    f"(status_codes={dict(status_codes)}, sample_error={sample_error})"
                )
        return result
    finally:
        if client is not None:
            from memory_engine.api.app import app

            app.dependency_overrides.clear()
        for k, prev in saved_env.items():
            if prev is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = prev
        if tmp_ctx is not None:
            tmp_ctx.cleanup()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Phase 6 load benchmark")
    parser.add_argument("--mode", choices=["smoke", "steady", "ramp", "spike", "soak"], default="steady")
    parser.add_argument("--duration", type=float, default=15.0)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--seed-memories", type=int, default=10_000)
    parser.add_argument("--tenants", type=int, default=20)
    parser.add_argument("--url", type=str, default=None)
    parser.add_argument("--keys-file", type=Path, default=None)
    parser.add_argument("--max-error-rate", type=float, default=None)
    parser.add_argument("--max-p95-ms", type=float, default=None)
    parser.add_argument("--min-endpoint-success-rate", type=float, default=0.99)
    parser.add_argument("--enable-indexing", action="store_true")
    parser.add_argument("--stub-chat", action="store_true")
    parser.add_argument("--unique-queries", action="store_true")
    parser.add_argument("--out", type=Path, default=None)
    args = parser.parse_args()

    result = run_benchmark(
        mode=args.mode,
        duration_seconds=args.duration,
        workers=args.workers,
        seed_memories=args.seed_memories,
        tenants=args.tenants,
        url=args.url,
        keys_file=args.keys_file,
        max_error_rate=args.max_error_rate,
        max_p95_ms=args.max_p95_ms,
        min_endpoint_success_rate=args.min_endpoint_success_rate,
        enable_indexing=args.enable_indexing,
        stub_chat=args.stub_chat,
        unique_queries=args.unique_queries,
    )
    text = json.dumps(result, indent=2)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

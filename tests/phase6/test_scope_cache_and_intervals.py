"""Tests for benchmark interval_series and read-only mode telemetry."""

from __future__ import annotations

import importlib.util
from pathlib import Path


def _load_run_benchmark():
    path = Path(__file__).resolve().parents[2] / "tests" / "load" / "run_benchmark.py"
    spec = importlib.util.spec_from_file_location("load_run_benchmark_intervals", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_benchmark_interval_series_and_read_only_mode(monkeypatch) -> None:
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2]))
    mod = _load_run_benchmark()
    result = mod.run_benchmark(
        mode="steady",
        duration_seconds=1.5,
        workers=2,
        seed_memories=20,
        tenants=2,
        enable_indexing=True,
        stub_chat=True,
        read_only=True,
        interval_seconds=1.0,
        min_endpoint_success_rate=0.99,
    )
    assert "POST /v1/memories" not in result["endpoints"]
    assert result["env"]["read_only"] is True
    series = result["interval_series"]
    assert isinstance(series, list) and len(series) >= 1
    first = series[0]
    assert {
        "offset_s",
        "count",
        "errors",
        "memories_stored",
        "p50_ms",
        "p95_ms",
        "p99_ms",
        "endpoint_p95_ms",
        "stage_timings_p95_ms",
    } <= set(first.keys())

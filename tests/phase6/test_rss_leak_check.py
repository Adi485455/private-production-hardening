"""Tests for docker stats RSS parsing and sustained memory-growth leak detection."""

from __future__ import annotations

import importlib.util
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest


def _load_run_benchmark():
    path = Path(__file__).resolve().parents[1] / "load" / "run_benchmark.py"
    spec = importlib.util.spec_from_file_location("run_benchmark_mod", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_parse_mem_to_mb_handles_docker_stats_units() -> None:
    rb = _load_run_benchmark()
    assert rb._parse_mem_to_mb("512MiB / 15.6GiB") == 512.0
    assert rb._parse_mem_to_mb("1.5GiB / 16GiB") == 1536.0
    assert rb._parse_mem_to_mb("2048KiB / 16GiB") == 2.0
    assert rb._parse_mem_to_mb("invalid") is None


def test_check_rss_growth_fails_on_growing_series() -> None:
    rb = _load_run_benchmark()
    samples = [
        {"rss_mb": 400.0},
        {"rss_mb": 420.0},
        {"rss_mb": 490.0},
        {"rss_mb": 560.0},
        {"rss_mb": 650.0},
    ]
    with pytest.raises(
        AssertionError,
        match="Sustained RSS growth detected on container:cognitive-memory-api",
    ):
        rb.check_rss_growth(
            samples,
            source="container:cognitive-memory-api",
            max_growth_pct=20.0,
            min_growth_mb=64.0,
        )


def test_check_rss_growth_allows_flat_and_warmup_jump() -> None:
    rb = _load_run_benchmark()
    samples = [
        {"rss_mb": 300.0},  # sample 0 before model load
        {"rss_mb": 495.0},  # baseline after warmup
        {"rss_mb": 510.0},
        {"rss_mb": 502.0},
        {"rss_mb": 515.0},
    ]
    summary = rb.check_rss_growth(samples, source="container:cognitive-memory-api")
    assert summary["first_mb"] == 300.0
    assert summary["baseline_mb"] == 495.0
    assert summary["last_mb"] == 515.0
    assert summary["max_mb"] == 515.0
    assert summary["growth_mb"] == 20.0


def test_rss_mb_fails_loudly_when_docker_stats_fails(monkeypatch) -> None:
    rb = _load_run_benchmark()
    monkeypatch.setattr(rb, "_container_rss_mb", lambda _name: None)
    with pytest.raises(
        RuntimeError, match="Refusing to fall back to client self_process RSS"
    ):
        rb._rss_mb("cognitive-memory-api")


def test_non_chat_503_outside_fault_window_fails_error_rate_gate(
    tmp_path: Path,
) -> None:
    rb = _load_run_benchmark()

    class _Ret503Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            n = int(self.headers.get("Content-Length", "0"))
            if n:
                self.rfile.read(n)
            if self.path == "/v1/memories/retrieve":
                code, body = 503, b'{"detail":"down"}'
            elif self.path == "/v1/memories":
                code, body = 201, b'{"memory_id":"m1"}'
            else:
                code, body = 200, b'{"answer":"ok"}'
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args) -> None:
            return

    server = HTTPServer(("127.0.0.1", 0), _Ret503Handler)
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        keys = tmp_path / "keys.json"
        keys.write_text(
            json.dumps([{"tenant_id": "t1", "api_key": "k"}]), encoding="utf-8"
        )
        with pytest.raises(AssertionError, match="Outside-fault error rate"):
            rb.run_benchmark(
                mode="smoke",
                duration_seconds=0.5,
                workers=2,
                url=f"http://127.0.0.1:{server.server_address[1]}",
                keys_file=keys,
                max_error_rate=0.01,
                max_p95_ms=500,
                fault_start_seconds=10.0,
                fault_end_seconds=20.0,
            )
    finally:
        server.shutdown()
        server.server_close()
        t.join(timeout=5)

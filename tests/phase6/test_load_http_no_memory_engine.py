"""Verify tests/load/run_benchmark.py HTTP mode and --help never import memory_engine."""

from __future__ import annotations

import json
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path


class _MockMemoryHandler(BaseHTTPRequestHandler):
    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        if length:
            self.rfile.read(length)
        if self.path == "/v1/memories/retrieve":
            body = json.dumps({"retrieval_mode": "hybrid", "items": []}).encode()
            code = 200
        elif self.path == "/v1/memories":
            body = json.dumps({"memory_id": "m1"}).encode()
            code = 201
        elif self.path == "/v1/chat":
            body = json.dumps({"answer": "ok"}).encode()
            code = 503
        else:
            body = b"{}"
            code = 404
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args) -> None:
        return


def test_run_benchmark_help_does_not_import_memory_engine() -> None:
    script = (
        "import runpy, sys; "
        "sys.modules['memory_engine'] = None; "
        "sys.argv = ['run_benchmark.py', '--help']; "
        "runpy.run_module('tests.load.run_benchmark', run_name='__main__')"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=30
    )
    assert proc.returncode == 0, f"STDERR:\n{proc.stderr}\nSTDOUT:\n{proc.stdout}"
    assert "--url" in proc.stdout


def test_run_benchmark_http_mode_does_not_import_memory_engine(tmp_path: Path) -> None:
    server = HTTPServer(("127.0.0.1", 0), _MockMemoryHandler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        keys_file = tmp_path / "keys.json"
        keys_file.write_text(
            json.dumps([{"tenant_id": "t1", "api_key": "dummy"}]), encoding="utf-8"
        )
        script = (
            "import sys; "
            "sys.modules['memory_engine'] = None; "
            "from pathlib import Path; "
            "from tests.load.run_benchmark import run_benchmark; "
            f"res = run_benchmark(mode='smoke', duration_seconds=0.5, workers=2, "
            f"url='http://127.0.0.1:{port}', keys_file=Path({str(keys_file)!r})); "
            "assert res['env']['execution'] == 'http'; "
            "assert res['summary']['total_requests'] > 0; "
            "print('OK', res['summary']['total_requests'])"
        )
        proc = subprocess.run(
            [sys.executable, "-c", script], capture_output=True, text=True, timeout=30
        )
        assert proc.returncode == 0, f"STDERR:\n{proc.stderr}\nSTDOUT:\n{proc.stdout}"
        assert proc.stdout.strip().startswith("OK ")
    finally:
        server.shutdown()
        server.server_close()
        t.join(timeout=5)

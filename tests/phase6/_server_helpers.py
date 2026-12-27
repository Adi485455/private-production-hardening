"""Shared helpers for subprocess uvicorn tests (port 0, bounded /health polling)."""

from __future__ import annotations

import os
import socket
import subprocess
import time
import urllib.request


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_for_server_health(
    port: int,
    proc: subprocess.Popen[str] | subprocess.Popen[bytes],
    *,
    path: str = "/health",
    timeout_seconds: float | None = None,
) -> None:
    """Poll `http://127.0.0.1:<port><path>` until 200 or fail with captured output."""
    limit = (
        timeout_seconds
        if timeout_seconds is not None
        else float(os.getenv("MEMORY_TEST_STARTUP_TIMEOUT_SECONDS", "60"))
    )
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out, err = proc.communicate(timeout=5)
            raise AssertionError(
                f"Server exited early with code {proc.returncode} before {path} became ready.\n"
                f"STDOUT:\n{out}\nSTDERR:\n{err}"
            )
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{port}{path}", timeout=2
            ) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.15)
    proc.terminate()
    try:
        out, err = proc.communicate(timeout=5)
    except Exception:
        proc.kill()
        out, err = proc.communicate(timeout=5)
    raise AssertionError(
        f"Server did not become ready at {path} within {limit:.1f}s.\n"
        f"STDOUT:\n{out}\nSTDERR:\n{err}"
    )


def stop_server(proc: subprocess.Popen[str] | subprocess.Popen[bytes]) -> int:
    """Terminate (or kill) a subprocess server and close its stdout/stderr pipes."""
    if proc.poll() is None:
        proc.terminate()
    try:
        proc.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.communicate(timeout=5)
    return int(proc.returncode or 0)

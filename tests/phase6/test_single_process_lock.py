"""Tests for SingleProcessLock (.api.lock) and production entrypoint WEB_CONCURRENCY guard."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from memory_engine.api.process_lock import SingleProcessLock

from ._server_helpers import free_port, stop_server, wait_for_server_health


def test_single_process_lock_blocks_second_holder_and_releases(tmp_path: Path) -> None:
    lock1 = SingleProcessLock(tmp_path)
    lock2 = SingleProcessLock(tmp_path)
    lock1.acquire()
    try:
        with pytest.raises(RuntimeError, match=r"\.api\.lock"):
            lock2.acquire()
    finally:
        lock1.release()
    lock2.acquire()
    lock2.release()


def test_entrypoint_exits_nonzero_on_web_concurrency_2(tmp_path: Path) -> None:
    env = os.environ.copy()
    env["MEMORY_DATA_DIR"] = str(tmp_path / "data")
    env["MEMORY_ENV"] = "production"
    env["MEMORY_KEY_PEPPER"] = "prod-pepper-at-least-16-chars"
    env["MEMORY_API_KEYS"] = "strong-prod-key-1234567890"
    env["MEMORY_METRICS_TOKEN"] = "strong-metrics-token-123456"
    env["WEB_CONCURRENCY"] = "2"
    env["MEMORY_INDEXING_ENABLED"] = "false"
    env["MEMORY_WARM_EMBEDDINGS_ON_STARTUP"] = "false"

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "memory_engine.api.entrypoint",
            "--port",
            str(free_port()),
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode != 0, (
        f"Expected non-zero exit, got 0.\nSTDOUT: {proc.stdout}\nSTDERR: {proc.stderr}"
    )
    assert "single API process" in proc.stderr


def test_two_uvicorn_subprocesses_against_same_data_dir_second_fails(
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "shared_data"
    port1 = free_port()
    port2 = free_port()
    env = os.environ.copy()
    env["MEMORY_DATA_DIR"] = str(data_dir)
    env["MEMORY_INDEXING_ENABLED"] = "false"
    env["MEMORY_WARM_EMBEDDINGS_ON_STARTUP"] = "false"

    p1 = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "memory_engine.api.app:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port1),
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_for_server_health(port1, p1)
        p2 = subprocess.run(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "memory_engine.api.app:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(port2),
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert p2.returncode != 0, (
            f"Second uvicorn should fail!\nSTDOUT: {p2.stdout}\nSTDERR: {p2.stderr}"
        )
        assert ".api.lock" in (p2.stdout + p2.stderr)
    finally:
        stop_server(p1)


def test_uvicorn_workers_2_fails_to_start_workers(tmp_path: Path) -> None:
    env = os.environ.copy()
    env["MEMORY_DATA_DIR"] = str(tmp_path / "workers_data")
    env["MEMORY_INDEXING_ENABLED"] = "false"
    env["MEMORY_WARM_EMBEDDINGS_ON_STARTUP"] = "false"

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "memory_engine.api.app:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(free_port()),
            "--workers",
            "2",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    combined = proc.stdout + proc.stderr
    assert "Application startup failed" in combined
    assert ".api.lock" in combined

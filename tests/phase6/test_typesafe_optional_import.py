"""Test that the API imports cleanly without typesafe_sdk and typesafe fails clearly."""

from __future__ import annotations

import subprocess
import sys


def test_app_imports_without_typesafe_sdk_and_adapter_fails_clearly() -> None:
    script = (
        "import sys\n"
        "sys.modules['typesafe_sdk'] = None\n"
        "import memory_engine.api.app\n"
        "from memory_engine.decision.typesafe_adapter import TypeSafeJEVAdapter\n"
        "from memory_engine.formation.candidate import CandidateBuilder\n"
        "from memory_engine.formation.ingestion import ExperienceIngestor\n"
        "cand = CandidateBuilder().build(ExperienceIngestor().ingest('test'))\n"
        "try:\n"
        "    TypeSafeJEVAdapter().evaluate(cand, ())\n"
        "except ImportError as exc:\n"
        "    assert 'typesafe' in str(exc).lower(), str(exc)\n"
        "else:\n"
        "    raise AssertionError('Expected ImportError when typesafe_sdk is blocked')\n"
        "print('OK')\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, f"STDOUT: {proc.stdout}\nSTDERR: {proc.stderr}"
    assert "OK" in proc.stdout

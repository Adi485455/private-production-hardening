"""Tests for online SQLite backup CLI and automated restore drill."""

from __future__ import annotations

import importlib.util
from pathlib import Path


def test_restore_drill_verifies_checksum_integrity_and_no_erased_reappearance(tmp_path: Path) -> None:
    drill_path = Path(__file__).resolve().parents[2] / "scripts" / "restore_drill.py"
    spec = importlib.util.spec_from_file_location("restore_drill", drill_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    result = mod.run_restore_drill(tmp_path / "drill")
    assert result["status"] == "ok"
    assert result["checksum_verified"] is True
    assert result["integrity_check"] == "ok"
    assert result["replayed_tombstones"] == 1
    assert result["remaining_memories"] == 1

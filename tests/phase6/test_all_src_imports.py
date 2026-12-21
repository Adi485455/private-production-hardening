"""Verify every module under src/memory_engine imports cleanly without optional typesafe_sdk."""

from __future__ import annotations

import importlib
import pathlib
import sys


def test_every_src_module_imports_cleanly(monkeypatch) -> None:
    monkeypatch.setitem(sys.modules, "typesafe_sdk", None)
    root = pathlib.Path(__file__).resolve().parents[2] / "src"
    modules: list[str] = []
    for p in sorted(root.rglob("*.py")):
        if "__pycache__" in p.parts:
            continue
        if p.name == "__init__.py":
            mod = ".".join(p.relative_to(root).parent.parts)
        else:
            mod = ".".join(p.relative_to(root).with_suffix("").parts)
        if mod:
            modules.append(mod)
    assert len(modules) > 40
    for mod in modules:
        importlib.import_module(mod)

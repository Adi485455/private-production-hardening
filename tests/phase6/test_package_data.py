"""Verify non-.py runtime assets (Studio UI) are accessible via importlib.resources."""

from __future__ import annotations

from importlib import resources


def test_studio_ui_index_html_accessible_via_importlib_resources() -> None:
    index_html = resources.files("memory_engine.api").joinpath("static/index.html")
    assert index_html.is_file()
    text = index_html.read_text(encoding="utf-8")
    assert "Cognitive Memory" in text

"""Tests for docker stats RSS parsing and sustained memory-growth leak detection."""

from __future__ import annotations

import pytest

from tests.load.run_benchmark import _parse_mem_to_mb, check_rss_growth


def test_parse_mem_to_mb_handles_docker_stats_units() -> None:
    assert _parse_mem_to_mb("512MiB / 15.6GiB") == 512.0
    assert _parse_mem_to_mb("1.5GiB / 16GiB") == 1536.0
    assert _parse_mem_to_mb("2048KiB / 16GiB") == 2.0
    assert _parse_mem_to_mb("invalid") is None


def test_check_rss_growth_fails_on_growing_series() -> None:
    samples = [
        {"rss_mb": 400.0},
        {"rss_mb": 420.0},
        {"rss_mb": 490.0},
        {"rss_mb": 560.0},
        {"rss_mb": 650.0},
    ]
    with pytest.raises(AssertionError, match="Sustained RSS growth detected on container:cognitive-memory-api"):
        check_rss_growth(samples, source="container:cognitive-memory-api", max_growth_pct=20.0, min_growth_mb=64.0)


def test_check_rss_growth_allows_flat_and_warmup_jump() -> None:
    samples = [
        {"rss_mb": 300.0},  # sample 0 before model load
        {"rss_mb": 495.0},  # baseline after warmup
        {"rss_mb": 510.0},
        {"rss_mb": 502.0},
        {"rss_mb": 515.0},
    ]
    summary = check_rss_growth(samples, source="container:cognitive-memory-api")
    assert summary["first_mb"] == 300.0
    assert summary["baseline_mb"] == 495.0
    assert summary["last_mb"] == 515.0
    assert summary["max_mb"] == 515.0
    assert summary["growth_mb"] == 20.0

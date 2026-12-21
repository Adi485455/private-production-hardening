"""Tests for production MEMORY_METRICS_TOKEN validation and single-worker enforcement."""

from __future__ import annotations

import pytest

from memory_engine.api.middleware import validate_production_secrets


def test_production_refuses_weak_metrics_token_and_multi_worker(monkeypatch) -> None:
    monkeypatch.setenv("MEMORY_ENV", "production")
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "prod-pepper-at-least-16-chars")
    monkeypatch.setenv("MEMORY_API_KEYS", "strong-prod-key-1234567890")

    monkeypatch.setenv("MEMORY_METRICS_TOKEN", "short")
    with pytest.raises(RuntimeError, match="MEMORY_METRICS_TOKEN"):
        validate_production_secrets()

    monkeypatch.setenv("MEMORY_METRICS_TOKEN", "strong-metrics-token-123456")
    monkeypatch.setenv("WEB_CONCURRENCY", "4")
    with pytest.raises(RuntimeError, match="single API process"):
        validate_production_secrets()

    monkeypatch.setenv("WEB_CONCURRENCY", "1")
    validate_production_secrets()

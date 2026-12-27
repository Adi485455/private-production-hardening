"""Tests verifying StubChatProvider works in non-prod load tests and is hard-refused in production."""

from __future__ import annotations

import pytest

from memory_engine.api.chat_provider import ChatProviderConfigError, build_chat_provider
from memory_engine.api.middleware import validate_production_secrets


def test_stub_chat_provider_allowed_in_development(monkeypatch) -> None:
    monkeypatch.setenv("MEMORY_ENV", "development")
    monkeypatch.setenv("MEMORY_CHAT_PROVIDER", "stub")
    provider = build_chat_provider()
    assert provider.provider_name == "stub"
    assert provider.generate(system_prompt="s", user_prompt="u") == "stub-response"


def test_stub_chat_provider_forbidden_in_production(monkeypatch) -> None:
    monkeypatch.setenv("MEMORY_ENV", "production")
    monkeypatch.setenv("MEMORY_CHAT_PROVIDER", "stub")
    monkeypatch.setenv("MEMORY_KEY_PEPPER", "prod-pepper-at-least-16-chars")
    monkeypatch.setenv("MEMORY_API_KEYS", "strong-prod-key-1234567890")
    monkeypatch.setenv("MEMORY_METRICS_TOKEN", "strong-metrics-token-123456")

    with pytest.raises(ChatProviderConfigError, match="forbidden when MEMORY_ENV=production"):
        build_chat_provider()

    with pytest.raises(RuntimeError, match="MEMORY_CHAT_PROVIDER=stub is forbidden"):
        validate_production_secrets()

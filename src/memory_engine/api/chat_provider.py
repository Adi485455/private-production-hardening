"""LLM chat provider abstraction (Gemini & Groq) with timeout and single retry."""

from __future__ import annotations

import logging
import os
from typing import Protocol

from memory_engine.resilience import (
    CircuitBreaker,
    CircuitOpenError,
    retry_with_backoff,
)

logger = logging.getLogger(__name__)

_PROVIDER_BREAKERS: dict[str, CircuitBreaker] = {}


def get_provider_breaker(name: str) -> CircuitBreaker:
    """Return a shared circuit breaker for an outbound LLM provider."""
    breaker = _PROVIDER_BREAKERS.get(name)
    if breaker is None:
        breaker = CircuitBreaker(f"chat:{name}")
        _PROVIDER_BREAKERS[name] = breaker
    return breaker


class ChatProviderConfigError(RuntimeError):
    """Raised when a chat provider is selected without a required API key."""


class ChatProviderError(RuntimeError):
    """Raised when an upstream LLM call fails after retry."""


class ChatProvider(Protocol):
    """Minimal interface for chat completion providers."""

    provider_name: str

    def generate(self, *, system_prompt: str, user_prompt: str) -> str: ...


class GeminiChatProvider:
    """Google Gemini chat provider via google-genai."""

    provider_name = "gemini"

    def __init__(
        self,
        *,
        api_key: str,
        model: str | None = None,
        timeout_seconds: float = 20.0,
    ) -> None:
        self.api_key = api_key
        self.model = model or os.getenv("MEMORY_GEMINI_MODEL", "gemini-3.5-flash-lite")
        self.timeout_seconds = timeout_seconds

    def generate(self, *, system_prompt: str, user_prompt: str) -> str:
        from google import genai
        from google.genai import types

        client = genai.Client(
            api_key=self.api_key,
            http_options={"timeout": int(self.timeout_seconds * 1000)},
        )

        def _call() -> str:
            response = client.models.generate_content(
                model=self.model,
                contents=user_prompt,
                config=types.GenerateContentConfig(
                    system_instruction=system_prompt,
                    temperature=0.3,
                ),
            )
            return (response.text or "").strip()

        try:
            return retry_with_backoff(
                _call,
                max_attempts=2,
                circuit_breaker=get_provider_breaker(self.provider_name),
            )
        except CircuitOpenError:
            try:
                from memory_engine.api.observability import METRICS

                METRICS.inc("llm_errors_total", {"provider": self.provider_name})
            except Exception:
                pass
            raise
        except Exception as exc:
            try:
                from memory_engine.api.observability import METRICS

                METRICS.inc("llm_errors_total", {"provider": self.provider_name})
            except Exception:
                pass
            raise ChatProviderError(
                f"Gemini chat failed after retry: {type(exc).__name__}"
            ) from exc


class GroqChatProvider:
    """Groq chat provider via groq SDK."""

    provider_name = "groq"

    def __init__(
        self,
        *,
        api_key: str,
        model: str | None = None,
        timeout_seconds: float = 20.0,
    ) -> None:
        self.api_key = api_key
        self.model = model or os.getenv("MEMORY_GROQ_MODEL", "openai/gpt-oss-20b")
        self.timeout_seconds = timeout_seconds

    def generate(self, *, system_prompt: str, user_prompt: str) -> str:
        from groq import Groq

        client = Groq(api_key=self.api_key, timeout=self.timeout_seconds)

        def _call() -> str:
            completion = client.chat.completions.create(
                model=self.model,
                messages=[
                    {"role": "system", "content": system_prompt},
                    {"role": "user", "content": user_prompt},
                ],
                temperature=0.3,
            )
            content = (
                completion.choices[0].message.content if completion.choices else ""
            )
            return (content or "").strip()

        try:
            return retry_with_backoff(
                _call,
                max_attempts=2,
                circuit_breaker=get_provider_breaker(self.provider_name),
            )
        except CircuitOpenError:
            raise
        except Exception as exc:
            raise ChatProviderError(
                f"Groq chat failed after retry: {type(exc).__name__}"
            ) from exc


class StubChatProvider:
    """Deterministic load-test-only chat provider. Forbidden in MEMORY_ENV=production."""

    provider_name = "stub"

    def generate(self, *, system_prompt: str, user_prompt: str) -> str:
        return "stub-response"


def build_chat_provider() -> ChatProvider:
    """Build the configured ChatProvider from MEMORY_CHAT_PROVIDER."""
    provider = os.getenv("MEMORY_CHAT_PROVIDER", "gemini").strip().lower()
    timeout = float(os.getenv("MEMORY_CHAT_TIMEOUT_SECONDS", "20"))

    if provider == "stub":
        if os.getenv("MEMORY_ENV", "development").strip().lower() == "production":
            raise ChatProviderConfigError(
                "MEMORY_CHAT_PROVIDER=stub is forbidden when MEMORY_ENV=production."
            )
        return StubChatProvider()

    if provider == "gemini":
        api_key = os.getenv("GEMINI_API_KEY", "").strip()
        if not api_key:
            raise ChatProviderConfigError(
                "MEMORY_CHAT_PROVIDER=gemini is selected, but GEMINI_API_KEY is not set."
            )
        return GeminiChatProvider(api_key=api_key, timeout_seconds=timeout)

    if provider == "groq":
        api_key = os.getenv("GROQ_API_KEY", "").strip()
        if not api_key:
            raise ChatProviderConfigError(
                "MEMORY_CHAT_PROVIDER=groq is selected, but GROQ_API_KEY is not set."
            )
        return GroqChatProvider(api_key=api_key, timeout_seconds=timeout)

    raise ChatProviderConfigError(
        f"Unknown MEMORY_CHAT_PROVIDER={provider!r}. Expected 'gemini' or 'groq'."
    )

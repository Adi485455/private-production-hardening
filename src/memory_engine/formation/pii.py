"""Optional pluggable PII redaction hook at ingestion (off by default)."""

from __future__ import annotations

import os
import re
from typing import Protocol, runtime_checkable


@runtime_checkable
class PIIRedactor(Protocol):
    """Protocol for pluggable ingestion-time PII redactors."""

    def redact(self, text: str) -> str: ...


class RegexPIIRedactor:
    """Default regex-based PII redactor covering common high-risk patterns."""

    _PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
        (
            re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
            "[REDACTED_EMAIL]",
        ),
        (re.compile(r"\b\d{3}-\d{2}-\d{4}\b"), "[REDACTED_SSN]"),
        (re.compile(r"\b(?:sk|gsk|pk)_[A-Za-z0-9_-]{12,}\b"), "[REDACTED_TOKEN]"),
        (re.compile(r"\b(?:sk|pk)-[A-Za-z0-9_-]{12,}\b"), "[REDACTED_TOKEN]"),
        (re.compile(r"\bAKIA[0-9A-Z]{16}\b"), "[REDACTED_AWS_KEY]"),
        (
            re.compile(
                r"(?<!\w)(?:\+?\d{1,3}[-.\s]?)?(?:\(?\d{3}\)?[-.\s]?)\d{3}[-.\s]?\d{4}(?!\w)"
            ),
            "[REDACTED_PHONE]",
        ),
        (re.compile(r"\b(?:\d[ -]?){13,19}\b"), "[REDACTED_CARD]"),
    )

    def redact(self, text: str) -> str:
        result = text
        for pattern, replacement in self._PATTERNS:
            result = pattern.sub(replacement, result)
        return result


def configured_pii_redaction_enabled() -> bool:
    """Validate and return MEMORY_PII_REDACTION_ENABLED (default false)."""
    raw = os.getenv("MEMORY_PII_REDACTION_ENABLED", "false").strip().lower()
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off", ""}:
        return False
    raise ValueError(
        f"Invalid MEMORY_PII_REDACTION_ENABLED={raw!r}. Expected true or false."
    )

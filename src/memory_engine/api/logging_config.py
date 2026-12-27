"""Log redaction filter to prevent secrets, tracebacks, or query-string tokens in logs."""

from __future__ import annotations

import logging
import os
import re

_TOKEN_PATTERNS = (
    re.compile(r"cme_[A-Za-z0-9_-]+"),
    re.compile(r"gsk_[A-Za-z0-9_-]+"),
    re.compile(r"apikey_[A-Za-z0-9_-]+"),
    re.compile(r"AIza[A-Za-z0-9_-]+"),
    re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9._-]+"),
    re.compile(r"(?i)([?&](?:api_key|key|token|secret|password)=)[^&\s]+"),
)


def redact_secrets(text: str) -> str:
    """Replace known secret formats, query-string tokens, and env secrets with [REDACTED]."""
    out = text
    for pattern in _TOKEN_PATTERNS:
        if pattern.groups:
            out = pattern.sub(r"\1[REDACTED]", out)
        else:
            out = pattern.sub("[REDACTED]", out)

    for env_name in (
        "GEMINI_API_KEY",
        "GROQ_API_KEY",
        "TYPESAFE_API_KEY",
        "MEMORY_KEY_PEPPER",
    ):
        secret = os.getenv(env_name, "").strip()
        if secret and len(secret) >= 6:
            out = out.replace(secret, "[REDACTED]")
    return out


class RedactingFilter(logging.Filter):
    """Logging filter that scrubs secrets from messages, args, and tracebacks."""

    _formatter = logging.Formatter()

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.msg, str):
            record.msg = redact_secrets(record.msg)
        if record.args:
            if isinstance(record.args, tuple):
                record.args = tuple(
                    redact_secrets(a) if isinstance(a, str) else a for a in record.args
                )
            elif isinstance(record.args, dict):
                record.args = {
                    k: redact_secrets(v) if isinstance(v, str) else v
                    for k, v in record.args.items()
                }
        if record.exc_info:
            formatted = self._formatter.formatException(record.exc_info)
            record.exc_text = redact_secrets(formatted)
            record.exc_info = None
        elif isinstance(record.exc_text, str):
            record.exc_text = redact_secrets(record.exc_text)
        return True


def install_log_redaction() -> None:
    """Attach RedactingFilter idempotently to root and uvicorn loggers."""
    for name in ("", "uvicorn", "uvicorn.error", "uvicorn.access"):
        lgr = logging.getLogger(name)
        if not any(isinstance(f, RedactingFilter) for f in lgr.filters):
            lgr.addFilter(RedactingFilter())

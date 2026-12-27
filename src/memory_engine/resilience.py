"""Resilience primitives: circuit breaker, jittered backoff retry, and resource bounds."""

from __future__ import annotations

import logging
import os
import random
import time
from collections.abc import Callable
from threading import RLock
from typing import TypeVar

logger = logging.getLogger(__name__)
T = TypeVar("T")


class CircuitOpenError(RuntimeError):
    """Raised when an outbound call is rejected because its circuit breaker is open."""

    def __init__(self, name: str, retry_after_seconds: float) -> None:
        super().__init__(
            f"Circuit breaker {name!r} is open (retry after {retry_after_seconds:.1f}s)"
        )
        self.name = name
        self.retry_after_seconds = retry_after_seconds


class CircuitBreaker:
    """Thread-safe three-state circuit breaker (closed -> open -> half_open)."""

    def __init__(
        self,
        name: str,
        *,
        failure_threshold: int | None = None,
        recovery_timeout_seconds: float | None = None,
    ) -> None:
        self.name = name
        self.failure_threshold = (
            failure_threshold
            if failure_threshold is not None
            else configured_cb_failure_threshold()
        )
        self.recovery_timeout_seconds = (
            recovery_timeout_seconds
            if recovery_timeout_seconds is not None
            else configured_cb_recovery_seconds()
        )
        self._lock = RLock()
        self._state: str = "closed"
        self._failure_count: int = 0
        self._opened_at: float = 0.0

    @property
    def state(self) -> str:
        with self._lock:
            if (
                self._state == "open"
                and (time.monotonic() - self._opened_at)
                >= self.recovery_timeout_seconds
            ):
                self._state = "half_open"
            return self._state

    def before_call(self) -> None:
        with self._lock:
            current = self.state
            if current == "open":
                remaining = max(
                    0.1,
                    self.recovery_timeout_seconds
                    - (time.monotonic() - self._opened_at),
                )
                raise CircuitOpenError(self.name, remaining)

    def record_success(self) -> None:
        with self._lock:
            self._failure_count = 0
            self._state = "closed"

    def record_failure(self) -> None:
        with self._lock:
            self._failure_count += 1
            if (
                self._state == "half_open"
                or self._failure_count >= self.failure_threshold
            ):
                self._state = "open"
                self._opened_at = time.monotonic()
                try:
                    from memory_engine.api.observability import METRICS

                    METRICS.inc(
                        "circuit_breaker_state_changes_total",
                        {"breaker": self.name, "state": "open"},
                    )
                except Exception:
                    pass
                logger.warning(
                    "Circuit breaker %r opened after %d failures",
                    self.name,
                    self._failure_count,
                )

    def reset(self) -> None:
        with self._lock:
            self._state = "closed"
            self._failure_count = 0
            self._opened_at = 0.0


def retry_with_backoff(
    fn: Callable[[], T],
    *,
    max_attempts: int = 2,
    base_delay_seconds: float = 0.05,
    max_delay_seconds: float = 1.0,
    retryable_exceptions: tuple[type[BaseException], ...] = (Exception,),
    circuit_breaker: CircuitBreaker | None = None,
) -> T:
    """Invoke fn with jittered exponential backoff and optional circuit breaker."""
    if max_attempts < 1:
        raise ValueError("max_attempts must be >= 1")

    if circuit_breaker is not None:
        circuit_breaker.before_call()

    last_exc: BaseException | None = None
    for attempt in range(max_attempts):
        try:
            result = fn()
            if circuit_breaker is not None:
                circuit_breaker.record_success()
            return result
        except retryable_exceptions as exc:
            last_exc = exc
            if not is_transient_error(exc):
                raise
            if attempt + 1 < max_attempts:
                delay = min(max_delay_seconds, base_delay_seconds * (2**attempt))
                jitter = random.uniform(0.0, delay * 0.5)
                time.sleep(delay + jitter)

    if circuit_breaker is not None:
        circuit_breaker.record_failure()
    assert last_exc is not None
    raise last_exc


def configured_cb_failure_threshold() -> int:
    value = int(os.getenv("MEMORY_CB_FAILURE_THRESHOLD", "5"))
    if value < 1:
        raise ValueError("MEMORY_CB_FAILURE_THRESHOLD must be >= 1.")
    return value


def configured_cb_recovery_seconds() -> float:
    value = float(os.getenv("MEMORY_CB_RECOVERY_SECONDS", "30"))
    if value <= 0:
        raise ValueError("MEMORY_CB_RECOVERY_SECONDS must be > 0.")
    return value


def configured_max_concurrent_requests() -> int:
    value = int(os.getenv("MEMORY_MAX_CONCURRENT_REQUESTS", "64"))
    if value < 1:
        raise ValueError("MEMORY_MAX_CONCURRENT_REQUESTS must be >= 1.")
    return value


def configured_max_context_tokens() -> int:
    value = int(os.getenv("MEMORY_MAX_CONTEXT_TOKENS", "8000"))
    if value < 100:
        raise ValueError("MEMORY_MAX_CONTEXT_TOKENS must be >= 100.")
    return value


def configured_embedding_batch_size() -> int:
    value = int(os.getenv("MEMORY_EMBEDDING_BATCH_SIZE", "64"))
    if value < 1:
        raise ValueError("MEMORY_EMBEDDING_BATCH_SIZE must be >= 1.")
    return value


def _positive_float_env(name: str, default: str) -> float:
    value = float(os.getenv(name, default))
    if value <= 0:
        raise ValueError(f"{name} must be > 0.")
    return value


def configured_qdrant_timeout_seconds() -> float:
    return _positive_float_env("MEMORY_QDRANT_TIMEOUT_SECONDS", "5.0")


def configured_falkordb_timeout_seconds() -> float:
    return _positive_float_env("MEMORY_FALKORDB_TIMEOUT_SECONDS", "5.0")


def configured_embedding_timeout_seconds() -> float:
    return _positive_float_env("MEMORY_EMBEDDING_TIMEOUT_SECONDS", "10.0")


def configured_retrieval_deadline_seconds() -> float:
    return _positive_float_env("MEMORY_RETRIEVAL_DEADLINE_SECONDS", "5.0")


def configured_shutdown_grace_seconds() -> float:
    return _positive_float_env("MEMORY_SHUTDOWN_GRACE_SECONDS", "15.0")


def configured_index_sync_max_queue_depth() -> int:
    value = int(os.getenv("MEMORY_INDEX_SYNC_MAX_QUEUE_DEPTH", "10000"))
    if value < 1:
        raise ValueError("MEMORY_INDEX_SYNC_MAX_QUEUE_DEPTH must be >= 1.")
    return value


def configured_dream_max_candidates() -> int:
    value = int(os.getenv("MEMORY_DREAM_MAX_CANDIDATES", "200"))
    if value < 1:
        raise ValueError("MEMORY_DREAM_MAX_CANDIDATES must be >= 1.")
    return value


def is_transient_error(exc: BaseException) -> bool:
    """Classify only transient failures (timeouts, network, 429, 5xx) as retryable.

    Prefers explicit HTTP/RPC status codes when available (e.g. google-genai
    APIError.code, qdrant-client UnexpectedResponse.status_code) before falling
    back to exception types or messages.
    """
    if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
        return True
    status_code = getattr(exc, "status_code", None)
    if status_code is None:
        status_code = getattr(exc, "code", None)
    if isinstance(status_code, int):
        if status_code == 429 or 500 <= status_code < 600:
            return True
        if 400 <= status_code < 500:
            return False
    cls_name = type(exc).__name__.lower()
    if any(
        tok in cls_name
        for tok in (
            "timeout",
            "connecterror",
            "networkerror",
            "connectionerror",
            "ratelimit",
            "toomanyrequests",
        )
    ):
        return True
    msg = str(exc).lower()
    if any(
        tok in msg
        for tok in (
            "timeout",
            "timed out",
            "connection reset",
            "temporarily unavailable",
            "503",
            "502",
            "504",
            "429",
            "rate limit",
        )
    ):
        return True
    if any(
        tok in msg
        for tok in ("400", "401", "403", "404", "422", "invalid api key", "bad request")
    ):
        return False
    return False


def retry_sqlite_locked(
    fn: Callable[[], T],
    *,
    max_attempts: int = 4,
    base_delay_seconds: float = 0.05,
    max_delay_seconds: float = 0.5,
) -> T:
    """Retry a worker SQLite operation when encountering 'database is locked'/'busy'."""
    import sqlite3

    last_exc: sqlite3.OperationalError | None = None
    for attempt in range(max_attempts):
        try:
            return fn()
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            if "locked" not in msg and "busy" not in msg:
                raise
            last_exc = exc
            if attempt + 1 < max_attempts:
                delay = min(max_delay_seconds, base_delay_seconds * (2**attempt))
                time.sleep(delay + random.uniform(0.0, delay * 0.5))
            else:
                try:
                    from memory_engine.api.observability import METRICS

                    METRICS.inc("db_busy_total", {"component": "worker"})
                except Exception:
                    pass
    assert last_exc is not None
    raise last_exc

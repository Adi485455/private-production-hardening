"""Structured JSON logging, X-Request-ID context, and bounded-label Prometheus metrics."""

from __future__ import annotations

import contextvars
import hmac
import json
import logging
import os
import re
import time
from collections import defaultdict
from datetime import UTC, datetime
from threading import RLock
from uuid import uuid4

from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware

from memory_engine.api.logging_config import redact_secrets

REQUEST_ID_CTX: contextvars.ContextVar[str] = contextvars.ContextVar(
    "request_id", default="-"
)
TENANT_ID_CTX: contextvars.ContextVar[str] = contextvars.ContextVar(
    "tenant_id", default="-"
)

_HIST_BUCKETS: tuple[float, ...] = (
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
)
_SAFE_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


def sanitize_request_id(raw: str | None) -> str:
    """Accept only ^[A-Za-z0-9._-]{1,64}$; otherwise generate a fresh UUID hex."""
    candidate = (raw or "").strip()
    if _SAFE_REQUEST_ID_RE.match(candidate):
        return candidate
    return uuid4().hex


class JsonLogFormatter(logging.Formatter):
    """Emit structured JSON log records with secret/PII redaction."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "ts": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "request_id": REQUEST_ID_CTX.get(),
            "tenant_id": TENANT_ID_CTX.get(),
            "msg": redact_secrets(record.getMessage()),
        }
        if record.exc_info:
            payload["exc"] = redact_secrets(self.formatException(record.exc_info))
        return json.dumps(payload, ensure_ascii=False)


class MetricsRegistry:
    """Thread-safe Prometheus text-format registry with strictly bounded labels.

    Never accepts tenant_id, memory_id, or user content as label values.
    """

    def __init__(self) -> None:
        self._lock = RLock()
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = (
            defaultdict(float)
        )
        self._gauges: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
        self._hist_counts: dict[tuple[str, tuple[tuple[str, str], ...]], list[int]] = {}
        self._hist_sums: dict[tuple[str, tuple[tuple[str, str], ...]], float] = (
            defaultdict(float)
        )

    def reset(self) -> None:
        with self._lock:
            self._counters.clear()
            self._gauges.clear()
            self._hist_counts.clear()
            self._hist_sums.clear()

    def inc(
        self, name: str, labels: dict[str, str] | None = None, amount: float = 1.0
    ) -> None:
        key = (name, tuple(sorted((labels or {}).items())))
        with self._lock:
            self._counters[key] += amount

    def set_gauge(
        self, name: str, value: float, labels: dict[str, str] | None = None
    ) -> None:
        key = (name, tuple(sorted((labels or {}).items())))
        with self._lock:
            self._gauges[key] = float(value)

    def observe(
        self, name: str, value: float, labels: dict[str, str] | None = None
    ) -> None:
        key = (name, tuple(sorted((labels or {}).items())))
        with self._lock:
            buckets = self._hist_counts.get(key)
            if buckets is None:
                buckets = [0] * (len(_HIST_BUCKETS) + 1)
                self._hist_counts[key] = buckets
            for idx, bound in enumerate(_HIST_BUCKETS):
                if value <= bound:
                    buckets[idx] += 1
            buckets[-1] += 1
            self._hist_sums[key] += value

    @staticmethod
    def _fmt_labels(items: tuple[tuple[str, str], ...]) -> str:
        if not items:
            return ""
        inner = ",".join(f'{k}="{v.replace(chr(34), chr(39))}"' for k, v in items)
        return "{" + inner + "}"

    def render_prometheus(self) -> str:
        lines: list[str] = []
        with self._lock:
            seen_types: set[str] = set()
            for (name, labels), val in sorted(self._counters.items()):
                if name not in seen_types:
                    lines.append(f"# TYPE {name} counter")
                    seen_types.add(name)
                lines.append(f"{name}{self._fmt_labels(labels)} {val}")
            for (name, labels), val in sorted(self._gauges.items()):
                if name not in seen_types:
                    lines.append(f"# TYPE {name} gauge")
                    seen_types.add(name)
                lines.append(f"{name}{self._fmt_labels(labels)} {val}")
            for (name, labels), buckets in sorted(self._hist_counts.items()):
                if name not in seen_types:
                    lines.append(f"# TYPE {name} histogram")
                    seen_types.add(name)
                for idx, bound in enumerate(_HIST_BUCKETS):
                    b_labels = labels + (("le", str(bound)),)
                    lines.append(
                        f"{name}_bucket{self._fmt_labels(b_labels)} {buckets[idx]}"
                    )
                inf_labels = labels + (("le", "+Inf"),)
                lines.append(
                    f"{name}_bucket{self._fmt_labels(inf_labels)} {buckets[-1]}"
                )
                lines.append(
                    f"{name}_sum{self._fmt_labels(labels)} {self._hist_sums[(name, labels)]:.6f}"
                )
                lines.append(f"{name}_count{self._fmt_labels(labels)} {buckets[-1]}")
        return "\n".join(lines) + ("\n" if lines else "")


METRICS = MetricsRegistry()


def route_template(request: Request) -> str:
    route = request.scope.get("route")
    path = getattr(route, "path", None)
    return path if isinstance(path, str) else "unmatched"


def authorize_metrics_request(request: Request) -> bool:
    """Allow /metrics via MEMORY_METRICS_TOKEN or authenticated platform_admin scope."""
    token = os.getenv("MEMORY_METRICS_TOKEN", "").strip()
    if token:
        provided = request.headers.get("X-Metrics-Token", "").strip()
        if not provided:
            auth = request.headers.get("Authorization", "")
            if auth.lower().startswith("bearer "):
                provided = auth[7:].strip()
        if provided and hmac.compare_digest(provided, token):
            return True
    key_id = getattr(request.state, "key_id", "anonymous")
    if key_id == "anonymous" and token:
        return False
    scopes = getattr(request.state, "scopes", frozenset())
    return bool(scopes & {"platform_admin", "admin"})


class RequestObservabilityMiddleware(BaseHTTPMiddleware):
    """Propagate X-Request-ID, record bounded Prometheus metrics, and log metadata."""

    async def dispatch(self, request: Request, call_next):
        req_id = sanitize_request_id(request.headers.get("X-Request-ID"))
        tok_req = REQUEST_ID_CTX.set(req_id)
        tok_ten = TENANT_ID_CTX.set(getattr(request.state, "tenant_id", "-"))
        t0 = time.perf_counter()
        logger = logging.getLogger("memory_engine.http")
        try:
            response = await call_next(request)
            status_code = response.status_code
        except Exception:
            elapsed = time.perf_counter() - t0
            tmpl = route_template(request)
            METRICS.inc(
                "http_requests_total",
                {"method": request.method, "route": tmpl, "status": "500"},
            )
            METRICS.observe(
                "http_request_duration_seconds",
                elapsed,
                {"method": request.method, "route": tmpl},
            )
            REQUEST_ID_CTX.reset(tok_req)
            TENANT_ID_CTX.reset(tok_ten)
            raise

        elapsed = time.perf_counter() - t0
        tmpl = route_template(request)
        tenant_id = getattr(request.state, "tenant_id", "-")
        TENANT_ID_CTX.set(tenant_id)
        response.headers["X-Request-ID"] = req_id

        METRICS.inc(
            "http_requests_total",
            {"method": request.method, "route": tmpl, "status": str(status_code)},
        )
        METRICS.observe(
            "http_request_duration_seconds",
            elapsed,
            {"method": request.method, "route": tmpl},
        )
        if status_code == 429:
            METRICS.inc("rate_limit_rejections_total", {"route": tmpl})

        logger.info(
            "http_request method=%s route=%s status=%d latency_ms=%.2f",
            request.method,
            tmpl,
            status_code,
            elapsed * 1000.0,
        )
        REQUEST_ID_CTX.reset(tok_req)
        TENANT_ID_CTX.reset(tok_ten)
        return response

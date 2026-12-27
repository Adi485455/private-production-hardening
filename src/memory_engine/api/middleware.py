"""Optional X-API-Key authentication and in-memory rate limiting middleware."""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
import sqlite3
import time
from collections import defaultdict, deque
from datetime import UTC, datetime
from threading import RLock
from typing import Protocol, runtime_checkable

from fastapi import Request
from fastapi.responses import JSONResponse, Response
from starlette.middleware.base import BaseHTTPMiddleware

PUBLIC_PATHS = frozenset({"/", "/health", "/ready"})


@runtime_checkable
class RateLimitStore(Protocol):
    """Pluggable rate-limit backend interface (in-memory now, Redis-ready)."""

    def reset(self) -> None: ...
    def check(
        self, key: str, *, max_requests: int, window_seconds: int
    ) -> tuple[bool, int]: ...


class InMemoryRateLimiter:
    """Thread-safe sliding-window rate limiter keyed by API key or client IP."""

    def __init__(self) -> None:
        self._lock = RLock()
        self._buckets: dict[str, deque[float]] = defaultdict(deque)

    def reset(self) -> None:
        """Clear all tracked request timestamps."""
        with self._lock:
            self._buckets.clear()

    def check(
        self,
        key: str,
        *,
        max_requests: int,
        window_seconds: int,
    ) -> tuple[bool, int]:
        """Record a request if under limit; return (allowed, retry_after_seconds)."""
        if max_requests <= 0 or window_seconds <= 0:
            return True, 0

        now = time.monotonic()
        cutoff = now - window_seconds

        with self._lock:
            # Prune expired idle buckets periodically so unique IPs/keys cannot grow unboundedly.
            if len(self._buckets) > 1024:
                stale = [
                    k for k, dq in self._buckets.items() if not dq or dq[-1] <= cutoff
                ]
                for k in stale:
                    del self._buckets[k]
            bucket = self._buckets[key]
            while bucket and bucket[0] <= cutoff:
                bucket.popleft()

            if len(bucket) >= max_requests:
                retry_after = max(1, math.ceil(window_seconds - (now - bucket[0])))
                return False, retry_after

            bucket.append(now)
            return True, 0


_rate_limiter = InMemoryRateLimiter()
_failed_auth_limiter = InMemoryRateLimiter()


def get_rate_limiter() -> InMemoryRateLimiter:
    """Return the process-wide rate limiter."""
    return _rate_limiter


def get_failed_auth_limiter() -> InMemoryRateLimiter:
    """Return the pre-hash failed-auth rate limiter."""
    return _failed_auth_limiter


_WEAK_KEYS = frozenset(
    {"changeme", "test", "secret", "default", "password", "admin", "123456"}
)


def validate_production_secrets(db_path: str | None = None) -> None:
    """Refuse production startup if no API keys/pepper are configured or any key is weak."""
    if configured_memory_env() != "production":
        return
    from memory_engine.api.keys import configured_key_pepper

    configured_key_pepper()
    env_keys = _configured_api_keys()
    db_has_keys = False
    if db_path and db_path != ":memory:":
        from memory_engine.api.keys import ApiKeyStore

        db_has_keys = ApiKeyStore(db_path).has_active_keys()
    if not env_keys and not db_has_keys:
        raise RuntimeError(
            "MEMORY_ENV=production requires MEMORY_API_KEYS or at least one active DB API key."
        )
    metrics_token = os.getenv("MEMORY_METRICS_TOKEN", "").strip()
    if metrics_token and (
        metrics_token.lower() in _WEAK_KEYS or len(metrics_token) < 12
    ):
        raise RuntimeError(
            "MEMORY_ENV=production refuses weak or short (<12 chars) MEMORY_METRICS_TOKEN."
        )
    workers_env = os.getenv("UVICORN_WORKERS") or os.getenv("WEB_CONCURRENCY")
    if workers_env and int(workers_env) > 1:
        raise RuntimeError(
            "In-process MetricsRegistry and RateLimiter require a single API process per container "
            "(UVICORN_WORKERS/WEB_CONCURRENCY must be 1)."
        )
    for raw_key in env_keys:
        if raw_key.lower() in _WEAK_KEYS or len(raw_key) < 12:
            raise RuntimeError(
                "MEMORY_ENV=production refuses weak or short (<12 chars) API keys."
            )
    if os.getenv("MEMORY_CHAT_PROVIDER", "gemini").strip().lower() == "stub":
        raise RuntimeError(
            "MEMORY_CHAT_PROVIDER=stub is forbidden when MEMORY_ENV=production."
        )


def _seconds_until_utc_midnight() -> int:
    from datetime import timedelta

    now = datetime.now(UTC)
    tomorrow = now.replace(hour=0, minute=0, second=0, microsecond=0)
    return max(1, int(((tomorrow + timedelta(days=1)) - now).total_seconds()))


def _configured_api_keys() -> dict[str, str]:
    """Return mapping of raw_key -> tenant_id from MEMORY_API_KEYS.

    Supports both `raw_key` (maps to 'default') and `tenant_id:raw_key`.
    """
    raw = os.getenv("MEMORY_API_KEYS", "")
    mapping: dict[str, str] = {}
    for entry in raw.split(","):
        item = entry.strip()
        if not item:
            continue
        if ":" in item:
            tenant, key = item.split(":", 1)
            mapping[key.strip()] = tenant.strip() or "default"
        else:
            mapping[item] = "default"
    return mapping


def _resolve_env_api_key(provided: str, configured: dict[str, str]) -> str | None:
    for expected, tenant_id in configured.items():
        if hmac.compare_digest(provided, expected):
            return tenant_id
    return None


def _required_scopes(method: str, path: str) -> frozenset[str]:
    if (
        path.startswith("/v1/indexes")
        or path == "/v1/admin/audit"
        or path.startswith("/v1/admin/memories/")
        or path.startswith("/v1/admin/tenants/")
        or path == "/v1/admin/erasures"
    ):
        return frozenset({"platform_admin", "admin"})
    if path.startswith("/v1/admin"):
        return frozenset({"tenant_admin", "platform_admin", "admin"})
    if method == "GET" or path in {"/v1/memories/search", "/v1/memories/retrieve"}:
        return frozenset({"read"})
    return frozenset({"write"})


def configured_memory_env() -> str:
    env = os.getenv("MEMORY_ENV", "development").strip().lower()
    if env not in {"development", "production"}:
        raise ValueError(
            f"Invalid MEMORY_ENV={env!r}. Expected 'development' or 'production'."
        )
    return env


def configured_max_request_bytes() -> int:
    val = int(os.getenv("MEMORY_MAX_REQUEST_BYTES", "1048576"))
    if val < 1024:
        raise ValueError("MEMORY_MAX_REQUEST_BYTES must be at least 1024.")
    return val


def _extract_client_ip(request: Request) -> str:
    """Return the rightmost untrusted IP from X-Forwarded-For when direct peer is trusted."""
    direct_ip = request.client.host if request.client else "unknown"
    default_proxies = (
        "127.0.0.1,::1"
        if configured_memory_env() == "production"
        else "127.0.0.1,::1,testclient"
    )
    trusted = {
        p.strip()
        for p in os.getenv("MEMORY_TRUSTED_PROXIES", default_proxies).split(",")
        if p.strip()
    }
    if direct_ip not in trusted:
        return direct_ip
    xff = request.headers.get("X-Forwarded-For", "")
    hops = [h.strip() for h in xff.split(",") if h.strip()]
    for hop in reversed(hops):
        if hop not in trusted:
            return hop
    return hops[0] if hops else direct_ip


class SecurityHeadersAndHardeningMiddleware(BaseHTTPMiddleware):
    """Enforce request size caps, production docs disabling, and security headers."""

    DOCS_PATHS = frozenset(
        {"/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json"}
    )

    async def dispatch(self, request: Request, call_next):
        if (
            configured_memory_env() == "production"
            and request.url.path in self.DOCS_PATHS
        ):
            return JSONResponse(status_code=404, content={"detail": "Not Found"})

        max_bytes = configured_max_request_bytes()
        content_len = request.headers.get("Content-Length")
        if content_len is not None:
            try:
                if int(content_len) > max_bytes:
                    return JSONResponse(
                        status_code=413, content={"detail": "Request body too large"}
                    )
            except ValueError:
                return JSONResponse(
                    status_code=400, content={"detail": "Invalid Content-Length"}
                )

        if request.method in {"POST", "PATCH", "PUT"}:
            body = await request.body()
            if len(body) > max_bytes:
                return JSONResponse(
                    status_code=413, content={"detail": "Request body too large"}
                )

        response = await call_next(request)
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        if request.url.path.startswith("/v1/"):
            response.headers.setdefault("Cache-Control", "no-store")
        return response


class AuthAndRateLimitMiddleware(BaseHTTPMiddleware):
    """Enforce optional X-API-Key auth (env or SQLite salted hash), scopes, and rate limiting."""

    async def dispatch(self, request: Request, call_next):
        path = request.url.path
        if path in PUBLIC_PATHS:
            request.state.tenant_id = "default"
            request.state.key_id = "anonymous"
            request.state.scopes = frozenset(
                {"read", "write", "tenant_admin", "platform_admin", "admin"}
            )
            return await call_next(request)

        # Allow /metrics to authenticate solely via MEMORY_METRICS_TOKEN when configured
        if path == "/metrics":
            metrics_token = os.getenv("MEMORY_METRICS_TOKEN", "").strip()
            provided = request.headers.get("X-Metrics-Token", "").strip()
            if not provided:
                auth = request.headers.get("Authorization", "")
                if auth.lower().startswith("bearer "):
                    provided = auth[7:].strip()
            if (
                metrics_token
                and provided
                and hmac.compare_digest(provided, metrics_token)
            ):
                request.state.tenant_id = "metrics"
                request.state.key_id = "metrics_token"
                request.state.scopes = frozenset({"metrics"})
                return await call_next(request)

        from memory_engine.api.dependencies import get_memory_service
        from memory_engine.api.keys import ApiKeyStore

        configured_keys = _configured_api_keys()
        override = request.app.dependency_overrides.get(get_memory_service)
        service = override() if override is not None else None
        db_path = getattr(getattr(service, "repository", None), "database_path", None)
        key_store = ApiKeyStore(db_path) if db_path and db_path != ":memory:" else None
        db_has_keys = key_store.has_active_keys() if key_store is not None else False

        api_key = request.headers.get("X-API-Key", "").strip()

        if configured_keys or db_has_keys:
            client_ip = _extract_client_ip(request)
            fail_limit = int(os.getenv("MEMORY_FAILED_AUTH_RATE_LIMIT", "30"))
            fail_window = int(os.getenv("MEMORY_RATE_LIMIT_WINDOW_SECONDS", "60"))
            # Pre-hash check: if IP already hit failed-auth limit, reject with 429 before hashing
            if fail_limit > 0:
                bucket_key = f"fail_ip:{client_ip}"
                with _failed_auth_limiter._lock:
                    bucket = _failed_auth_limiter._buckets[bucket_key]
                    cutoff = time.monotonic() - fail_window
                    while bucket and bucket[0] <= cutoff:
                        bucket.popleft()
                    if len(bucket) >= fail_limit:
                        return JSONResponse(
                            status_code=429,
                            content={
                                "detail": "Too many failed authentication attempts"
                            },
                            headers={"Retry-After": str(fail_window)},
                        )

            matched_tenant = (
                _resolve_env_api_key(api_key, configured_keys)
                if (api_key and configured_keys)
                else None
            )
            scopes: frozenset[str] = frozenset(
                {"read", "write", "tenant_admin", "platform_admin", "admin"}
            )
            rate_key_id = (
                f"env:{hashlib.sha256(api_key.encode('utf-8')).hexdigest()[:16]}"
                if api_key
                else "env"
            )

            if matched_tenant is None and key_store is not None and api_key:
                try:
                    principal = key_store.verify_key(api_key)
                except sqlite3.OperationalError as exc:
                    if "locked" in str(exc).lower() or "busy" in str(exc).lower():
                        return JSONResponse(
                            status_code=503,
                            content={
                                "detail": "Database busy; please retry",
                                "error_code": "db_busy",
                            },
                            headers={"Retry-After": "1"},
                        )
                    raise
                if principal is not None:
                    matched_tenant = principal.tenant_id
                    scopes = principal.scopes
                    rate_key_id = principal.key_id

            if matched_tenant is None:
                if fail_limit > 0:
                    _failed_auth_limiter.check(
                        f"fail_ip:{client_ip}",
                        max_requests=fail_limit + 1,
                        window_seconds=fail_window,
                    )
                return JSONResponse(
                    status_code=401,
                    content={"detail": "Invalid or missing API key"},
                )

            needed_scopes = _required_scopes(request.method, path)
            if not (scopes & needed_scopes):
                return JSONResponse(
                    status_code=403,
                    content={
                        "detail": f"API key lacks required scope: {sorted(needed_scopes)}"
                    },
                )

            request.state.tenant_id = matched_tenant
            request.state.key_id = rate_key_id
            request.state.scopes = scopes
            rate_key = f"key:{rate_key_id}"
        else:
            request.state.tenant_id = "default"
            request.state.key_id = "anonymous"
            request.state.scopes = frozenset(
                {"read", "write", "tenant_admin", "platform_admin", "admin"}
            )
            client_ip = _extract_client_ip(request)
            rate_key = f"ip:{client_ip}"

        max_requests = int(os.getenv("MEMORY_RATE_LIMIT_REQUESTS", "120"))
        window_seconds = int(os.getenv("MEMORY_RATE_LIMIT_WINDOW_SECONDS", "60"))

        allowed, retry_after = _rate_limiter.check(
            rate_key,
            max_requests=max_requests,
            window_seconds=window_seconds,
        )
        if not allowed:
            return JSONResponse(
                status_code=429,
                content={"detail": "Rate limit exceeded"},
                headers={"Retry-After": str(retry_after)},
            )

        repo = getattr(service, "repository", None)
        if repo is None:
            from memory_engine.api.dependencies import get_memory_service as _gms

            ov = request.app.dependency_overrides.get(_gms)
            if ov is not None:
                repo = getattr(ov(), "repository", None)

        max_per_day = int(os.getenv("MEMORY_TENANT_MAX_REQUESTS_PER_DAY", "0"))
        if (
            max_per_day > 0
            and repo is not None
            and hasattr(repo, "check_and_increment_daily_quota")
        ):
            try:
                within_quota = repo.check_and_increment_daily_quota(
                    request.state.tenant_id, max_per_day=max_per_day
                )
            except sqlite3.OperationalError as exc:
                if "locked" in str(exc).lower() or "busy" in str(exc).lower():
                    return JSONResponse(
                        status_code=503,
                        content={
                            "detail": "Database busy; please retry",
                            "error_code": "db_busy",
                        },
                        headers={"Retry-After": "1"},
                    )
                raise
            if not within_quota:
                from memory_engine.api.observability import METRICS

                METRICS.inc("quota_rejections_total", {"kind": "daily_requests"})
                return JSONResponse(
                    status_code=429,
                    content={"detail": "Tenant daily request quota exceeded"},
                    headers={"Retry-After": str(_seconds_until_utc_midnight())},
                )

        return await call_next(request)


def configured_idempotency_ttl_seconds() -> int:
    value = int(os.getenv("MEMORY_IDEMPOTENCY_TTL_SECONDS", "86400"))
    if value < 1:
        raise ValueError("MEMORY_IDEMPOTENCY_TTL_SECONDS must be at least 1.")
    return value


def configured_idempotency_max_response_bytes() -> int:
    value = int(os.getenv("MEMORY_IDEMPOTENCY_MAX_RESPONSE_BYTES", "1048576"))
    if value < 64:
        raise ValueError("MEMORY_IDEMPOTENCY_MAX_RESPONSE_BYTES must be at least 64.")
    return value


class IdempotencyMiddleware(BaseHTTPMiddleware):
    """Persist and replay Idempotency-Key responses for POST/PATCH/DELETE writes."""

    WRITE_METHODS = frozenset({"POST", "PATCH", "DELETE"})

    @staticmethod
    def _principal_id(request: Request) -> str:
        tenant_id = getattr(request.state, "tenant_id", "default")
        api_key = request.headers.get("X-API-Key", "").strip()
        if api_key:
            key_hash = hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:16]
            return f"tenant:{tenant_id}:key:{key_hash}"
        return f"tenant:{tenant_id}:anonymous"

    async def dispatch(self, request: Request, call_next):
        if request.method not in self.WRITE_METHODS:
            return await call_next(request)

        key = request.headers.get("Idempotency-Key", "").strip()
        if not key:
            return await call_next(request)

        from memory_engine.api.dependencies import get_memory_service

        override = request.app.dependency_overrides.get(get_memory_service)
        service = override() if override is not None else get_memory_service()
        repo = getattr(service, "repository", None)
        claim_fn = getattr(repo, "claim_idempotency_key", None)
        complete_fn = getattr(repo, "complete_idempotency_key", None)
        release_fn = getattr(repo, "release_idempotency_key", None)
        if claim_fn is None or complete_fn is None or release_fn is None:
            return await call_next(request)

        body_bytes = await request.body()
        req_hash = hashlib.sha256(body_bytes).hexdigest()
        path = request.url.path
        principal = self._principal_id(request)
        ttl_seconds = configured_idempotency_ttl_seconds()

        try:
            claim = claim_fn(
                principal,
                key,
                request.method,
                path,
                request_hash=req_hash,
                ttl_seconds=ttl_seconds,
                tenant_id=getattr(request.state, "tenant_id", "default"),
            )
        except sqlite3.OperationalError as exc:
            if "locked" in str(exc).lower() or "busy" in str(exc).lower():
                return JSONResponse(
                    status_code=503,
                    content={
                        "detail": "Database busy; please retry",
                        "error_code": "db_busy",
                    },
                    headers={"Retry-After": "1"},
                )
            raise
        state = claim["state"]
        if state == "in_progress":
            return JSONResponse(
                status_code=409,
                content={
                    "detail": "Request with this Idempotency-Key is already in progress"
                },
            )
        if state == "mismatch":
            return JSONResponse(
                status_code=422,
                content={
                    "detail": "Idempotency-Key reused with a different request payload"
                },
            )
        if state == "completed":
            return JSONResponse(
                status_code=int(claim["status_code"]),
                content=json.loads(claim["response_json"]),
                headers={"Idempotency-Replayed": "true"},
            )

        try:
            response = await call_next(request)
            resp_body = b"".join([chunk async for chunk in response.body_iterator])
        except Exception:
            release_fn(principal, key, request.method, path)
            raise

        max_bytes = configured_idempotency_max_response_bytes()
        if 200 <= response.status_code < 500 and len(resp_body) <= max_bytes:
            try:
                decoded = resp_body.decode("utf-8")
                json.loads(decoded)
                complete_fn(
                    principal,
                    key,
                    request.method,
                    path,
                    status_code=response.status_code,
                    response_json=decoded,
                    ttl_seconds=ttl_seconds,
                )
            except (UnicodeDecodeError, json.JSONDecodeError):
                release_fn(principal, key, request.method, path)
        else:
            release_fn(principal, key, request.method, path)

        return Response(
            content=resp_body,
            status_code=response.status_code,
            headers=dict(response.headers),
            media_type=response.media_type,
        )


class ConcurrencyLimitMiddleware(BaseHTTPMiddleware):
    """Bound concurrent in-flight requests and shed excess load with 503."""

    def __init__(self, app, max_concurrent: int | None = None) -> None:
        super().__init__(app)
        self._explicit_max = max_concurrent
        self._lock = RLock()
        self._active = 0

    async def dispatch(self, request: Request, call_next):
        if request.url.path in PUBLIC_PATHS:
            return await call_next(request)
        if getattr(request.app.state, "shutting_down", False):
            return JSONResponse(
                status_code=503,
                content={
                    "detail": "Server is shutting down",
                    "error_code": "shutting_down",
                },
                headers={"Retry-After": "5"},
            )
        from memory_engine.resilience import configured_max_concurrent_requests

        limit = (
            self._explicit_max
            if self._explicit_max is not None
            else configured_max_concurrent_requests()
        )
        with self._lock:
            if self._active >= limit:
                return JSONResponse(
                    status_code=503,
                    content={
                        "detail": "Server busy; max concurrent requests reached",
                        "error_code": "backpressure",
                    },
                    headers={"Retry-After": "1"},
                )
            self._active += 1
            request.app.state.in_flight = self._active
        try:
            return await call_next(request)
        finally:
            with self._lock:
                self._active -= 1
                request.app.state.in_flight = self._active

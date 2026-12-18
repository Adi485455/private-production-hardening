"""Optional X-API-Key authentication and in-memory rate limiting middleware."""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import os
import time
from collections import defaultdict, deque
from datetime import datetime, timezone
from threading import RLock
from typing import Protocol, runtime_checkable

from fastapi import Request
from fastapi.responses import JSONResponse, Response
from starlette.middleware.base import BaseHTTPMiddleware


PUBLIC_PATHS = frozenset({"/", "/health"})


@runtime_checkable
class RateLimitStore(Protocol):
    """Pluggable rate-limit backend interface (in-memory now, Redis-ready)."""

    def reset(self) -> None: ...
    def check(self, key: str, *, max_requests: int, window_seconds: int) -> tuple[bool, int]: ...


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


_WEAK_KEYS = frozenset({"changeme", "test", "secret", "default", "password", "admin", "123456"})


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
    for raw_key in env_keys:
        if raw_key.lower() in _WEAK_KEYS or len(raw_key) < 12:
            raise RuntimeError(
                "MEMORY_ENV=production refuses weak or short (<12 chars) API keys."
            )


def _seconds_until_utc_midnight() -> int:
    from datetime import timedelta

    now = datetime.now(timezone.utc)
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
    if path.startswith("/v1/indexes") or path == "/v1/admin/audit":
        return frozenset({"platform_admin", "admin"})
    if path.startswith("/v1/admin"):
        return frozenset({"tenant_admin", "platform_admin", "admin"})
    if method == "GET" or path in {"/v1/memories/search", "/v1/memories/retrieve"}:
        return frozenset({"read"})
    return frozenset({"write"})


def configured_memory_env() -> str:
    env = os.getenv("MEMORY_ENV", "development").strip().lower()
    if env not in {"development", "production"}:
        raise ValueError(f"Invalid MEMORY_ENV={env!r}. Expected 'development' or 'production'.")
    return env


def configured_max_request_bytes() -> int:
    val = int(os.getenv("MEMORY_MAX_REQUEST_BYTES", "1048576"))
    if val < 1024:
        raise ValueError("MEMORY_MAX_REQUEST_BYTES must be at least 1024.")
    return val


def _extract_client_ip(request: Request) -> str:
    direct_ip = request.client.host if request.client else "unknown"
    default_proxies = "127.0.0.1,::1" if configured_memory_env() == "production" else "127.0.0.1,::1,testclient"
    trusted = {
        p.strip()
        for p in os.getenv("MEMORY_TRUSTED_PROXIES", default_proxies).split(",")
        if p.strip()
    }
    if direct_ip in trusted:
        forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
        if forwarded:
            return forwarded
    return direct_ip


class SecurityHeadersAndHardeningMiddleware(BaseHTTPMiddleware):
    """Enforce request size caps, production docs disabling, and security headers."""

    DOCS_PATHS = frozenset({"/docs", "/docs/oauth2-redirect", "/redoc", "/openapi.json"})

    async def dispatch(self, request: Request, call_next):
        if configured_memory_env() == "production" and request.url.path in self.DOCS_PATHS:
            return JSONResponse(status_code=404, content={"detail": "Not Found"})

        max_bytes = configured_max_request_bytes()
        content_len = request.headers.get("Content-Length")
        if content_len is not None:
            try:
                if int(content_len) > max_bytes:
                    return JSONResponse(status_code=413, content={"detail": "Request body too large"})
            except ValueError:
                return JSONResponse(status_code=400, content={"detail": "Invalid Content-Length"})

        if request.method in {"POST", "PATCH", "PUT"}:
            body = await request.body()
            if len(body) > max_bytes:
                return JSONResponse(status_code=413, content={"detail": "Request body too large"})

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
            request.state.scopes = frozenset({"read", "write", "tenant_admin", "platform_admin", "admin"})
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
                            content={"detail": "Too many failed authentication attempts"},
                            headers={"Retry-After": str(fail_window)},
                        )

            matched_tenant = _resolve_env_api_key(api_key, configured_keys) if (api_key and configured_keys) else None
            scopes: frozenset[str] = frozenset({"read", "write", "tenant_admin", "platform_admin", "admin"})
            rate_key_id = "env"

            if matched_tenant is None and key_store is not None and api_key:
                principal = key_store.verify_key(api_key)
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
                    content={"detail": f"API key lacks required scope: {sorted(needed_scopes)}"},
                )

            request.state.tenant_id = matched_tenant
            request.state.key_id = rate_key_id
            request.state.scopes = scopes
            rate_key = f"key:{rate_key_id}"
        else:
            request.state.tenant_id = "default"
            request.state.key_id = "anonymous"
            request.state.scopes = frozenset({"read", "write", "tenant_admin", "platform_admin", "admin"})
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
        if max_per_day > 0 and repo is not None and hasattr(repo, "check_and_increment_daily_quota"):
            if not repo.check_and_increment_daily_quota(request.state.tenant_id, max_per_day=max_per_day):
                return JSONResponse(
                    status_code=429,
                    content={"detail": "Tenant daily request quota exceeded"},
                    headers={"Retry-After": str(_seconds_until_utc_midnight())},
                )

        max_memories = int(os.getenv("MEMORY_TENANT_MAX_MEMORIES", "0"))
        if (
            max_memories > 0
            and request.method == "POST"
            and path in {"/v1/memories", "/v1/experiences", "/v1/conversations/ingest"}
            and repo is not None
            and hasattr(repo, "count_tenant_memories")
        ):
            if repo.count_tenant_memories(request.state.tenant_id) >= max_memories:
                return JSONResponse(
                    status_code=429,
                    content={"detail": "Tenant memory storage quota exceeded"},
                    headers={"Retry-After": "3600"},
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
        api_key = request.headers.get("X-API-Key", "").strip()
        if api_key:
            return f"key:{hashlib.sha256(api_key.encode('utf-8')).hexdigest()[:16]}"
        return "anonymous"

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

        claim = claim_fn(
            principal,
            key,
            request.method,
            path,
            request_hash=req_hash,
            ttl_seconds=ttl_seconds,
        )
        state = claim["state"]
        if state == "in_progress":
            return JSONResponse(
                status_code=409,
                content={"detail": "Request with this Idempotency-Key is already in progress"},
            )
        if state == "mismatch":
            return JSONResponse(
                status_code=422,
                content={"detail": "Idempotency-Key reused with a different request payload"},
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

        configured_keys = _configured_api_keys()
        api_key = request.headers.get("X-API-Key", "").strip()

        if configured_keys:
            if not api_key or not _is_valid_api_key(api_key, configured_keys):
                return JSONResponse(
                    status_code=401,
                    content={"detail": "Invalid or missing API key"},
                )
            rate_key = f"key:{api_key}"
        else:
            forwarded = request.headers.get("X-Forwarded-For", "").split(",")[0].strip()
            client_ip = forwarded or (request.client.host if request.client else "unknown")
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
        if max_per_day > 0 and repo is not None and hasattr(repo, "check_and_increment_daily_quota"):
            if not repo.check_and_increment_daily_quota(request.state.tenant_id, max_per_day=max_per_day):
                return JSONResponse(
                    status_code=429,
                    content={"detail": "Tenant daily request quota exceeded"},
                    headers={"Retry-After": str(_seconds_until_utc_midnight())},
                )

        max_memories = int(os.getenv("MEMORY_TENANT_MAX_MEMORIES", "0"))
        if (
            max_memories > 0
            and request.method == "POST"
            and path in {"/v1/memories", "/v1/experiences", "/v1/conversations/ingest"}
            and repo is not None
            and hasattr(repo, "count_tenant_memories")
        ):
            if repo.count_tenant_memories(request.state.tenant_id) >= max_memories:
                return JSONResponse(
                    status_code=429,
                    content={"detail": "Tenant memory storage quota exceeded"},
                    headers={"Retry-After": "3600"},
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
        api_key = request.headers.get("X-API-Key", "").strip()
        if api_key:
            return f"key:{hashlib.sha256(api_key.encode('utf-8')).hexdigest()[:16]}"
        return "anonymous"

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

        claim = claim_fn(
            principal,
            key,
            request.method,
            path,
            request_hash=req_hash,
            ttl_seconds=ttl_seconds,
        )
        state = claim["state"]
        if state == "in_progress":
            return JSONResponse(
                status_code=409,
                content={"detail": "Request with this Idempotency-Key is already in progress"},
            )
        if state == "mismatch":
            return JSONResponse(
                status_code=422,
                content={"detail": "Idempotency-Key reused with a different request payload"},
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

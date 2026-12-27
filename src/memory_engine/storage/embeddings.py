"""Local embedding generation for cognitive memory retrieval."""

from __future__ import annotations

import hashlib
import inspect
import os
import threading
import time
from collections import OrderedDict
from functools import lru_cache
from threading import RLock
from typing import Any

import numpy as np
from sentence_transformers import SentenceTransformer

DEFAULT_MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
DEFAULT_MODEL_REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
DEFAULT_EMBEDDING_DIMENSION = 384
DEFAULT_EMBEDDING_CACHE_SIZE = 4096


def configured_embedding_cache_size() -> int:
    raw = os.getenv(
        "MEMORY_EMBEDDING_CACHE_SIZE", str(DEFAULT_EMBEDDING_CACHE_SIZE)
    ).strip()
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(
            f"MEMORY_EMBEDDING_CACHE_SIZE must be an integer >= 0, got {raw!r}"
        ) from exc
    if value < 0:
        raise ValueError(f"MEMORY_EMBEDDING_CACHE_SIZE must be >= 0, got {value}")
    return value


class EmbeddingService:
    """Generate normalized semantic embeddings for memory content with a content-hash LRU cache."""

    def __init__(
        self,
        model_name: str = DEFAULT_MODEL_NAME,
        revision: str | None = DEFAULT_MODEL_REVISION,
        cache_size: int | None = None,
    ) -> None:
        self.model_name = model_name
        self.revision = revision
        self._model: SentenceTransformer | None = None
        self._lock = RLock()
        self._cache_size = (
            configured_embedding_cache_size()
            if cache_size is None
            else max(0, int(cache_size))
        )
        self._cache: OrderedDict[str, list[float]] = OrderedDict()
        self._cache_hits = 0
        self._cache_misses = 0
        self._local = threading.local()

    def last_timings_ms(self) -> dict[str, float]:
        """Return this thread's most recent embed() lock-wait and encode durations (ms)."""
        return {
            "embed_lock_wait_ms": round(
                float(getattr(self._local, "lock_wait_ms", 0.0)), 3
            ),
            "embed_encode_ms": round(float(getattr(self._local, "encode_ms", 0.0)), 3),
        }

    @staticmethod
    def _cache_key(text: str) -> str:
        return hashlib.sha256(text.encode("utf-8")).hexdigest()

    def _cache_get(self, key: str) -> list[float] | None:
        if self._cache_size == 0:
            return None
        with self._lock:
            val = self._cache.get(key)
            if val is not None:
                self._cache.move_to_end(key)
                self._cache_hits += 1
                return list(val)
            self._cache_misses += 1
            return None

    def _cache_put(self, key: str, vector: list[float]) -> None:
        if self._cache_size == 0:
            return
        with self._lock:
            self._cache[key] = list(vector)
            self._cache.move_to_end(key)
            while len(self._cache) > self._cache_size:
                self._cache.popitem(last=False)

    def cache_stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "hits": self._cache_hits,
                "misses": self._cache_misses,
                "size": len(self._cache),
                "max_size": self._cache_size,
            }

    def evict(self, text: str) -> bool:
        """Remove one text's cached vector by content hash. Returns True if evicted."""
        key = self._cache_key(text)
        with self._lock:
            return self._cache.pop(key, None) is not None

    def clear_cache(self) -> None:
        with self._lock:
            self._cache.clear()
            self._cache_hits = 0
            self._cache_misses = 0

    def _get_model(self) -> SentenceTransformer:
        """Load the model lazily when embeddings are first requested."""
        with self._lock:
            if self._model is None:
                params = inspect.signature(SentenceTransformer).parameters
                kwargs: dict[str, Any] = {}
                if "revision" in params and self.revision:
                    kwargs["revision"] = self.revision
                if "trust_remote_code" in params:
                    kwargs["trust_remote_code"] = False
                self._model = SentenceTransformer(self.model_name, **kwargs)
            return self._model

    def embed(self, text: str) -> list[float]:
        """Convert one non-empty text into a normalized vector (content-hash LRU cached)."""
        if not text.strip():
            raise ValueError("Cannot generate an embedding for empty text")

        key = self._cache_key(text)
        cached = self._cache_get(key)
        if cached is not None:
            self._local.lock_wait_ms = 0.0
            self._local.encode_ms = 0.0
            return cached

        model = self._get_model()

        t_wait = time.perf_counter()
        with self._lock:
            t_acquired = time.perf_counter()
            vector = model.encode(
                text,
                normalize_embeddings=True,
                convert_to_numpy=True,
            )
            t_done = time.perf_counter()
        self._local.lock_wait_ms = (t_acquired - t_wait) * 1000.0
        self._local.encode_ms = (t_done - t_acquired) * 1000.0

        result = np.asarray(vector, dtype=np.float32)

        if result.ndim != 1:
            raise ValueError("Expected a one-dimensional embedding")

        if result.size != DEFAULT_EMBEDDING_DIMENSION:
            raise ValueError(
                "Unexpected embedding dimension: "
                f"expected {DEFAULT_EMBEDDING_DIMENSION}, "
                f"got {result.size}"
            )

        if not np.isfinite(result).all():
            raise ValueError("Embedding contains non-finite values")

        vec_list: list[float] = [float(x) for x in result.tolist()]
        self._cache_put(key, vec_list)
        return vec_list

    def embed_batch(
        self, texts: list[str], *, batch_size: int | None = None
    ) -> list[list[float]]:
        """Embed multiple texts in bounded chunks, serving cached content-hash hits directly."""
        from memory_engine.resilience import configured_embedding_batch_size

        size = (
            batch_size if batch_size is not None else configured_embedding_batch_size()
        )
        if size < 1:
            raise ValueError("batch_size must be >= 1")
        if not texts:
            return []
        for t in texts:
            if not t.strip():
                raise ValueError("Cannot generate an embedding for empty text")

        results: list[list[float] | None] = [None] * len(texts)
        missing_indices: list[int] = []
        missing_keys: list[str] = []
        missing_texts: list[str] = []
        seen_miss_key_to_vec: dict[str, list[float]] = {}

        for idx, t in enumerate(texts):
            key = self._cache_key(t)
            cached = self._cache_get(key)
            if cached is not None:
                results[idx] = cached
            else:
                missing_indices.append(idx)
                missing_keys.append(key)
                missing_texts.append(t)

        if missing_texts:
            model = self._get_model()
            with self._lock:
                for start in range(0, len(missing_texts), size):
                    chunk = missing_texts[start : start + size]
                    vectors = model.encode(
                        chunk,
                        batch_size=len(chunk),
                        normalize_embeddings=True,
                        convert_to_numpy=True,
                    )
                    arr = np.asarray(vectors, dtype=np.float32)
                    if arr.ndim == 1:
                        arr = arr.reshape(1, -1)
                    for offset, row in enumerate(arr):
                        if (
                            row.size != DEFAULT_EMBEDDING_DIMENSION
                            or not np.isfinite(row).all()
                        ):
                            raise ValueError("Invalid batch embedding output")
                        vec_list = row.tolist()
                        orig_idx = missing_indices[start + offset]
                        key = missing_keys[start + offset]
                        results[orig_idx] = vec_list
                        if key not in seen_miss_key_to_vec:
                            seen_miss_key_to_vec[key] = vec_list
                            self._cache_put(key, vec_list)

        return [r for r in results if r is not None]


@lru_cache(maxsize=1)
def get_embedding_service() -> EmbeddingService:
    """Return the process-wide embedding service."""
    return EmbeddingService()

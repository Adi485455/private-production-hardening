"""Tests for content-hash LRU cache in EmbeddingService."""

from __future__ import annotations

import numpy as np
import pytest

from memory_engine.storage.embeddings import DEFAULT_EMBEDDING_DIMENSION, EmbeddingService


class _CountingFakeModel:
    def __init__(self) -> None:
        self.calls = 0
        self.encoded_items = 0

    def encode(self, text_or_list, normalize_embeddings=True, convert_to_numpy=True, batch_size=None):
        self.calls += 1
        if isinstance(text_or_list, list):
            self.encoded_items += len(text_or_list)
            return np.full((len(text_or_list), DEFAULT_EMBEDDING_DIMENSION), 0.1, dtype=np.float32)
        self.encoded_items += 1
        return np.full((DEFAULT_EMBEDDING_DIMENSION,), 0.1, dtype=np.float32)


def test_embed_caches_by_content_hash_and_evicts_lru() -> None:
    svc = EmbeddingService(cache_size=2)
    fake = _CountingFakeModel()
    svc._model = fake  # type: ignore[assignment]

    v1 = svc.embed("hello world")
    v2 = svc.embed("hello world")
    assert v1 == v2
    assert fake.calls == 1
    assert svc.cache_stats() == {"hits": 1, "misses": 1, "size": 1, "max_size": 2}

    # Mutating returned copy must not corrupt cache
    v1[0] = 999.0
    assert svc.embed("hello world")[0] == pytest.approx(0.1)

    # "hello world" is now LRU; inserting "third text" evicts "hello world"
    svc.embed("second text")
    svc.embed("third text")
    assert svc.cache_stats()["size"] == 2

    # "second text" was kept (cache hit -> calls stays 3); "hello world" was evicted (miss -> calls becomes 4)
    svc.embed("second text")
    assert fake.calls == 3
    svc.embed("hello world")
    assert fake.calls == 4


def test_embed_batch_encodes_only_cache_misses() -> None:
    svc = EmbeddingService(cache_size=10)
    fake = _CountingFakeModel()
    svc._model = fake  # type: ignore[assignment]

    svc.embed("cached item")
    assert fake.encoded_items == 1

    out = svc.embed_batch(["cached item", "new item 1", "new item 2"])
    assert len(out) == 3
    assert fake.encoded_items == 3  # only the 2 misses were encoded
    assert svc.cache_stats()["hits"] == 1


def test_embed_cache_size_zero_disables_caching() -> None:
    svc = EmbeddingService(cache_size=0)
    fake = _CountingFakeModel()
    svc._model = fake  # type: ignore[assignment]

    svc.embed("same")
    svc.embed("same")
    assert fake.calls == 2

"""Hybrid graph-vector retrieval engine with Reciprocal Rank Fusion (RRF)."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from dataclasses import dataclass, field
from datetime import datetime, timezone
import inspect
import logging
import threading
import time
from typing import Any

from memory_engine.formation.extractor import EntityExtractor
from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import MemoryStatus
from memory_engine.resilience import (
    CircuitBreaker,
    CircuitOpenError,
    configured_falkordb_timeout_seconds,
    configured_max_context_tokens,
    configured_qdrant_timeout_seconds,
    configured_retrieval_deadline_seconds,
    is_transient_error,
)

logger = logging.getLogger(__name__)

_STAGE_BREAKERS: dict[str, CircuitBreaker] = {}
_RETRIEVAL_EXECUTOR = ThreadPoolExecutor(max_workers=8, thread_name_prefix="retrieval-io")
_RETRIEVAL_QUEUE_SEM = threading.BoundedSemaphore(16)


def _submit_bounded(fn, *args, timeout: float, **kwargs):
    """Run fn on the single bounded shared executor without spawning threads."""
    if not _RETRIEVAL_QUEUE_SEM.acquire(blocking=False):
        raise RuntimeError("executor_saturated")
    fut = _RETRIEVAL_EXECUTOR.submit(fn, *args, **kwargs)

    def _release(_f) -> None:
        _RETRIEVAL_QUEUE_SEM.release()

    fut.add_done_callback(_release)
    return fut.result(timeout=timeout)


def get_retrieval_breaker(stage: str) -> CircuitBreaker:
    cb = _STAGE_BREAKERS.get(stage)
    if cb is None:
        cb = CircuitBreaker(f"retrieval:{stage}")
        _STAGE_BREAKERS[stage] = cb
    return cb


def reset_retrieval_breakers() -> None:
    """Clear cached retrieval circuit breakers (useful between tests or reloads)."""
    _STAGE_BREAKERS.clear()


@dataclass(frozen=True, slots=True)
class RankedMemoryResult:
    """One retrieved and ranked memory with provenance metadata."""

    memory: Any
    score: float
    relation: str
    vector_rank: int | None = None
    graph_rank: int | None = None
    evidence: list[dict[str, Any]] = field(default_factory=list)
    evidence_complete: bool = True
    evidence_errors: list[str] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class RetrievalOutput:
    """Complete hybrid retrieval output with token-compression telemetry."""

    items: tuple[RankedMemoryResult, ...]
    context: str
    context_truncated: bool
    raw_history_tokens_estimate: int
    context_tokens_estimate: int
    retrieval_mode: str = "hybrid"
    degraded_reasons: tuple[str, ...] = ()


class RetrievalEngine:
    """Combine Qdrant vector search, FalkorDB/embedded graph expansion, and RRF."""

    def __init__(
        self,
        *,
        memory_service: Any,
        evidence_registry: Any,
        vector_index: Any | None = None,
        graph_index: Any | None = None,
        entity_extractor: EntityExtractor | None = None,
        rrf_k: int = 60,
    ) -> None:
        self.memory_service = memory_service
        self.evidence_registry = evidence_registry
        self.vector_index = vector_index
        self.graph_index = graph_index
        self.entity_extractor = entity_extractor or EntityExtractor()
        self.rrf_k = rrf_k

    def retrieve(
        self,
        query: str,
        *,
        scope: str = "user",
        tenant_id: str = "default",
        limit: int = 10,
        score_threshold: float | None = None,
        max_context_tokens: int = 3000,
        at_time: datetime | None = None,
    ) -> RetrievalOutput:
        """Run hybrid vector + graph retrieval with deadlines, circuit breakers, and SQLite verification."""
        now = at_time or datetime.now(timezone.utc)
        max_context_tokens = min(max_context_tokens, configured_max_context_tokens())
        deadline_at = time.monotonic() + configured_retrieval_deadline_seconds()
        candidate_limit = max(limit * 3, 20)
        degraded_reasons: list[str] = []
        vector_ok = False
        graph_ok = False

        # 1. Semantic vector seeds (bounded timeout + circuit breaker)
        vector_ranks: dict[str, int] = {}
        vector_scores: dict[str, float] = {}
        if self.vector_index is not None:
            vec_cb = get_retrieval_breaker("vector")
            remaining = deadline_at - time.monotonic()
            stage_timeout = min(configured_qdrant_timeout_seconds(), remaining)
            if stage_timeout <= 0:
                degraded_reasons.append("timeout:vector")
            else:
                try:
                    vec_cb.before_call()
                    vec_kwargs: dict[str, Any] = {
                        "scope": scope,
                        "limit": candidate_limit,
                        "score_threshold": score_threshold,
                    }
                    if "tenant_id" in inspect.signature(self.vector_index.search).parameters:
                        vec_kwargs["tenant_id"] = tenant_id
                    seeds = _submit_bounded(self.vector_index.search, query, timeout=stage_timeout, **vec_kwargs)
                    vec_cb.record_success()
                    vector_ok = True
                    for idx, row in enumerate(seeds, start=1):
                        mid = str(row.get("memory_id") or "")
                        if mid:
                            vector_ranks[mid] = idx
                            vector_scores[mid] = float(row.get("score", 0.0))
                except FuturesTimeoutError:
                    vec_cb.record_failure()
                    degraded_reasons.append("timeout:vector")
                    logger.warning("Vector search timed out after %.2fs", stage_timeout)
                except CircuitOpenError:
                    degraded_reasons.append("circuit_open:vector")
                except Exception as exc:
                    if str(exc) == "executor_saturated":
                        vec_cb.record_failure()
                        degraded_reasons.append("overloaded:vector")
                    else:
                        if is_transient_error(exc):
                            vec_cb.record_failure()
                        degraded_reasons.append(f"vector_unavailable:{type(exc).__name__}")
                    logger.warning("Vector search degraded to fallback (%s)", type(exc).__name__)

        # 2. Graph expansion (bounded timeout + circuit breaker)
        graph_ranks: dict[str, int] = {}
        if self.graph_index is not None:
            graph_cb = get_retrieval_breaker("graph")
            remaining = deadline_at - time.monotonic()
            stage_timeout = min(configured_falkordb_timeout_seconds(), remaining)
            if stage_timeout <= 0:
                degraded_reasons.append("timeout:graph")
            else:
                def _run_graph() -> dict[str, int]:
                    ranks: dict[str, int] = {}
                    seed_ids = list(vector_ranks.keys())[:10]
                    rank_counter = 1
                    if seed_ids:
                        exp_kwargs: dict[str, Any] = {"scope": scope, "limit": candidate_limit}
                        if "tenant_id" in inspect.signature(self.graph_index.expand_from_memories).parameters:
                            exp_kwargs["tenant_id"] = tenant_id
                        for row in self.graph_index.expand_from_memories(seed_ids, **exp_kwargs):
                            mid = str(row.get("memory_id") or "")
                            if mid and mid not in ranks:
                                ranks[mid] = rank_counter
                                rank_counter += 1
                    if hasattr(self.graph_index, "search_related_memories"):
                        query_entities = self.entity_extractor.extract(query, scope=scope, tenant_id=tenant_id)
                        rel_params = inspect.signature(self.graph_index.search_related_memories).parameters
                        for ent in query_entities:
                            rel_kwargs: dict[str, Any] = {"scope": scope, "limit": limit}
                            if "tenant_id" in rel_params:
                                rel_kwargs["tenant_id"] = tenant_id
                            for row in self.graph_index.search_related_memories(str(ent.entity_id), **rel_kwargs):
                                mid = str(row.get("memory_id") or "")
                                if mid and mid not in ranks:
                                    ranks[mid] = rank_counter
                                    rank_counter += 1
                    return ranks

                try:
                    graph_cb.before_call()
                    graph_ranks = _submit_bounded(_run_graph, timeout=stage_timeout)
                    graph_cb.record_success()
                    graph_ok = True
                except FuturesTimeoutError:
                    graph_cb.record_failure()
                    degraded_reasons.append("timeout:graph")
                    logger.warning("Graph expansion timed out after %.2fs", stage_timeout)
                except CircuitOpenError:
                    degraded_reasons.append("circuit_open:graph")
                except Exception as exc:
                    if str(exc) == "executor_saturated":
                        graph_cb.record_failure()
                        degraded_reasons.append("overloaded:graph")
                    else:
                        if is_transient_error(exc):
                            graph_cb.record_failure()
                        degraded_reasons.append(f"graph_unavailable:{type(exc).__name__}")
                    logger.warning("Graph expansion degraded (%s)", type(exc).__name__)

        # 3. Lexical fallback if indexes are unavailable or disabled
        all_ids = list(dict.fromkeys([*vector_ranks.keys(), *graph_ranks.keys()]))
        used_lexical = False
        if not all_ids and (self.vector_index is None or not vector_ok):
            used_lexical = True
            q_tokens = {w for w in query.casefold().split() if len(w) > 2}
            scored_fallback: list[tuple[float, str]] = []
            for mem in self._list_tenant_memories(tenant_id):
                if mem.scope != scope or mem.status != MemoryStatus.ACTIVE:
                    continue
                m_tokens = set(mem.content.casefold().split())
                overlap = len(q_tokens & m_tokens)
                if overlap > 0:
                    scored_fallback.append((overlap / max(len(q_tokens), 1), str(mem.memory_id)))
            scored_fallback.sort(reverse=True)
            for idx, (sc, mid) in enumerate(scored_fallback[:limit], start=1):
                vector_ranks[mid] = idx
                vector_scores[mid] = sc
            all_ids = [mid for _, mid in scored_fallback[:limit]]

        if used_lexical:
            retrieval_mode = "lexical"
        elif vector_ok and graph_ok:
            retrieval_mode = "hybrid"
        elif vector_ok:
            retrieval_mode = "vector_only"
        elif graph_ok:
            retrieval_mode = "graph_only"
        else:
            retrieval_mode = "lexical"

        # 4. Verify in canonical SQLite & compute RRF + importance/confidence score
        scored_items: list[tuple[float, RankedMemoryResult]] = []
        for mid in all_ids:
            try:
                memory = self._get_tenant_memory(MemoryId(value=mid), tenant_id)
            except (KeyError, ValueError):
                continue

            if memory.tenant_id != tenant_id or memory.status != MemoryStatus.ACTIVE or memory.scope != scope:
                continue
            if memory.valid_until is not None and memory.valid_until < now:
                continue

            v_rank = vector_ranks.get(mid)
            g_rank = graph_ranks.get(mid)
            rrf_score = 0.0
            if v_rank is not None:
                rrf_score += 1.0 / (self.rrf_k + v_rank)
            if g_rank is not None:
                rrf_score += 0.85 / (self.rrf_k + g_rank)
            # Blend normalized RRF with semantic score and memory salience
            raw_v = vector_scores.get(mid, 0.0)
            combined_score = round(
                (rrf_score * 30.0) + (0.45 * raw_v) + (0.10 * memory.importance) + (0.05 * memory.confidence),
                4,
            )

            evidence_items: list[dict[str, Any]] = []
            evidence_errors: list[str] = []
            for ev_id in memory.evidence_ids:
                try:
                    ev = self.evidence_registry.get(ev_id)
                    content = self.evidence_registry.get_content(ev_id).decode("utf-8")
                    evidence_items.append(
                        {
                            "evidence_id": str(ev.evidence_id),
                            "source": ev.source,
                            "content_hash": ev.content_hash,
                            "observed_at": ev.observed_at,
                            "source_uri": ev.source_uri,
                            "source_span": ev.source_span,
                            "metadata": ev.metadata,
                            "content": content,
                        }
                    )
                except (KeyError, ValueError, UnicodeDecodeError, RuntimeError) as exc:
                    evidence_errors.append(f"{ev_id}: {type(exc).__name__}")

            relation = "hybrid" if (v_rank and g_rank) else ("semantic" if v_rank else "graph")
            scored_items.append(
                (
                    combined_score,
                    RankedMemoryResult(
                        memory=memory,
                        score=combined_score,
                        relation=relation,
                        vector_rank=v_rank,
                        graph_rank=g_rank,
                        evidence=evidence_items,
                        evidence_complete=not evidence_errors,
                        evidence_errors=evidence_errors,
                    ),
                )
            )

        scored_items.sort(key=lambda pair: pair[0], reverse=True)
        top_results = tuple(item for _, item in scored_items[:limit])

        # 5. Token-budgeted context assembly
        max_chars = max_context_tokens * 4
        blocks: list[str] = []
        remaining = max_chars
        context_truncated = False
        for item in top_results:
            evidence_text = "\n".join(
                f"Evidence {ev['evidence_id']} (source={ev['source']}; "
                f"hash={ev['content_hash']}): {ev['content']}"
                for ev in item.evidence
            )
            block = f"[{item.relation}; memory={item.memory.memory_id}] {item.memory.content}"
            if evidence_text:
                block += "\n" + evidence_text
            separator = "\n\n" if blocks else ""
            available = remaining - len(separator)
            if available <= 0:
                context_truncated = True
                break
            if len(block) > available:
                blocks.append(separator + block[:available])
                context_truncated = True
                break
            blocks.append(separator + block)
            remaining -= len(separator) + len(block)

        context = "".join(blocks)
        all_scope_chars = sum(
            len(m.content)
            for m in self._list_tenant_memories(tenant_id)
            if m.scope == scope and m.status == MemoryStatus.ACTIVE
        )
        raw_tokens = max(1, all_scope_chars // 4)
        ctx_tokens = max(0, len(context) // 4)

        try:
            from memory_engine.api.observability import METRICS

            METRICS.inc("retrieval_mode_total", {"mode": retrieval_mode})
            for dr in degraded_reasons:
                METRICS.inc("retrieval_degraded_total", {"reason": dr.split(":", 1)[0]})
        except Exception:
            pass

        return RetrievalOutput(
            items=top_results,
            context=context,
            context_truncated=context_truncated,
            raw_history_tokens_estimate=raw_tokens,
            context_tokens_estimate=ctx_tokens,
            retrieval_mode=retrieval_mode,
            degraded_reasons=tuple(degraded_reasons),
        )

    def _get_tenant_memory(self, memory_id: MemoryId, tenant_id: str) -> Any:
        if "tenant_id" in inspect.signature(self.memory_service.get).parameters:
            return self.memory_service.get(memory_id, tenant_id=tenant_id)
        mem = self.memory_service.get(memory_id)
        if getattr(mem, "tenant_id", "default") != tenant_id:
            raise KeyError(str(memory_id))
        return mem

    def _list_tenant_memories(self, tenant_id: str) -> tuple[Any, ...]:
        if "tenant_id" in inspect.signature(self.memory_service.list_memories).parameters:
            return self.memory_service.list_memories(tenant_id=tenant_id)
        return tuple(
            m for m in self.memory_service.list_memories()
            if getattr(m, "tenant_id", "default") == tenant_id
        )

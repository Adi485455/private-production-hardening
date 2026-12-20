"""Per-tenant retention policy evaluation and execution (Dream Engine)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from memory_engine.kernel.models import MemoryStatus


@dataclass(frozen=True, slots=True)
class RetentionPolicy:
    """Configurable retention rules per tenant (0 / 0.0 means disabled)."""

    max_age_days: int = 0
    min_importance: float = 0.0
    evidence_ttl_days: int = 0

    def __post_init__(self) -> None:
        if self.max_age_days < 0:
            raise ValueError("max_age_days must be >= 0")
        if not (0.0 <= self.min_importance <= 1.0):
            raise ValueError("min_importance must be between 0.0 and 1.0")
        if self.evidence_ttl_days < 0:
            raise ValueError("evidence_ttl_days must be >= 0")


@dataclass(frozen=True, slots=True)
class RetentionReport:
    """Structured report returned by a retention pass (dry-run or live)."""

    tenant_id: str
    dry_run: bool
    evaluated_count: int
    archived_candidates: list[dict[str, Any]] = field(default_factory=list)
    evidence_expired_candidates: list[dict[str, Any]] = field(default_factory=list)
    applied_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant_id,
            "dry_run": self.dry_run,
            "evaluated_count": self.evaluated_count,
            "archived_candidates": self.archived_candidates,
            "evidence_expired_candidates": self.evidence_expired_candidates,
            "applied_count": self.applied_count,
        }


def configured_retention_policy() -> RetentionPolicy:
    """Load and validate default retention policy from environment variables."""
    max_age_raw = os.getenv("MEMORY_RETENTION_MAX_AGE_DAYS", "0").strip()
    min_imp_raw = os.getenv("MEMORY_RETENTION_MIN_IMPORTANCE", "0.0").strip()
    ev_ttl_raw = os.getenv("MEMORY_RETENTION_EVIDENCE_TTL_DAYS", "0").strip()
    try:
        max_age = int(max_age_raw)
        min_imp = float(min_imp_raw)
        ev_ttl = int(ev_ttl_raw)
    except ValueError as exc:
        raise ValueError(
            "Invalid retention env vars; expected int days and float min_importance."
        ) from exc
    return RetentionPolicy(
        max_age_days=max_age,
        min_importance=min_imp,
        evidence_ttl_days=ev_ttl,
    )


def run_retention_pass(
    memory_service: Any,
    policy: RetentionPolicy,
    *,
    tenant_id: str = "default",
    dry_run: bool = True,
    now: datetime | None = None,
) -> RetentionReport:
    """Evaluate retention rules for tenant_id; archive only when dry_run=False."""
    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is None:
        current_time = current_time.replace(tzinfo=timezone.utc)

    memories = [
        m for m in memory_service.list_memories(tenant_id=tenant_id)
        if m.status == MemoryStatus.ACTIVE
    ]

    archived_candidates: list[dict[str, Any]] = []
    evidence_expired: list[dict[str, Any]] = []
    applied = 0

    for mem in memories:
        created = mem.created_at
        if created.tzinfo is None:
            created = created.replace(tzinfo=timezone.utc)
        age_days = (current_time - created).total_seconds() / 86400.0

        reasons: list[str] = []
        if policy.max_age_days > 0 and age_days >= policy.max_age_days:
            reasons.append("max_age_exceeded")
        if policy.min_importance > 0.0 and mem.importance < policy.min_importance:
            reasons.append("below_min_importance")

        if reasons:
            archived_candidates.append(
                {
                    "memory_id": str(mem.memory_id),
                    "age_days": round(age_days, 2),
                    "importance": mem.importance,
                    "reasons": reasons,
                }
            )
            if not dry_run:
                memory_service.archive(mem.memory_id, expected_version=mem.version)
                applied += 1

        if policy.evidence_ttl_days > 0 and age_days >= policy.evidence_ttl_days:
            evidence_expired.append(
                {
                    "memory_id": str(mem.memory_id),
                    "age_days": round(age_days, 2),
                    "evidence_count": len(mem.evidence_ids),
                }
            )

    return RetentionReport(
        tenant_id=tenant_id,
        dry_run=dry_run,
        evaluated_count=len(memories),
        archived_candidates=archived_candidates,
        evidence_expired_candidates=evidence_expired,
        applied_count=applied,
    )

"""Deterministic retrieval evaluation harness (Recall@1, Recall@3, Recall@5, MRR).

No LLM calls required. Supports CI regression gating via --check-baseline.
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path

from memory_engine.kernel.ids import MemoryId
from memory_engine.kernel.models import Memory, MemoryType
from memory_engine.retrieval.engine import RetrievalEngine, reset_retrieval_breakers
from memory_engine.storage.evidence_registry import EvidenceRegistry
from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SUBSET = ROOT / "evaluation" / "locomo_subset.json"


def run_eval(subset_path: Path = DEFAULT_SUBSET) -> dict[str, object]:
    data = json.loads(subset_path.read_text(encoding="utf-8"))
    reset_retrieval_breakers()
    with tempfile.TemporaryDirectory() as d:
        base = Path(d)
        repo = SQLiteMemoryRepository(base / "m.sqlite3")
        ev_reg = EvidenceRegistry(base / "ev", ObjectStore(base / "obj"), sqlite_repository=repo)
        svc = PersistentMemoryService(repo)
        key_to_id: dict[str, str] = {}
        id_to_key: dict[str, str] = {}
        for item in data["memories"]:
            ev = ev_reg.prepare(item["content"].encode("utf-8"), source="eval", tenant_id="eval")
            mem = svc.create(
                Memory(
                    memory_id=MemoryId.new(),
                    content=item["content"],
                    memory_type=MemoryType.SEMANTIC,
                    evidence_ids=(ev.evidence_id,),
                    scope="user",
                    tenant_id="eval",
                ),
                evidence=ev,
            )
            key_to_id[item["key"]] = str(mem.memory_id)
            id_to_key[str(mem.memory_id)] = item["key"]

        eng = RetrievalEngine(memory_service=svc, evidence_registry=ev_reg, vector_index=None, graph_index=None)
        r1 = r3 = r5 = 0
        mrr_sum = 0.0
        for q in data["queries"]:
            out = eng.retrieve(q["query"], scope="user", tenant_id="eval", limit=5)
            ranked_keys = [id_to_key.get(str(it.memory.memory_id), "") for it in out.items]
            rel = set(q["relevant"])
            if any(k in rel for k in ranked_keys[:1]):
                r1 += 1
            if any(k in rel for k in ranked_keys[:3]):
                r3 += 1
            if any(k in rel for k in ranked_keys[:5]):
                r5 += 1
            for rank, k in enumerate(ranked_keys, start=1):
                if k in rel:
                    mrr_sum += 1.0 / rank
                    break

        n = max(len(data["queries"]), 1)
        return {
            "version": data["version"],
            "dataset_kind": data["dataset_kind"],
            "queries": len(data["queries"]),
            "recall_at_1": round(r1 / n, 4),
            "recall_at_3": round(r3 / n, 4),
            "recall_at_5": round(r5 / n, 4),
            "mrr": round(mrr_sum / n, 4),
        }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--subset", type=Path, default=DEFAULT_SUBSET)
    parser.add_argument("--out", type=Path, default=None)
    parser.add_argument("--check-baseline", type=Path, default=None)
    parser.add_argument("--max-drop", type=float, default=0.02)
    args = parser.parse_args()

    result = run_eval(args.subset)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2))

    if args.check_baseline is not None:
        baseline = json.loads(args.check_baseline.read_text(encoding="utf-8"))
        for metric in ("recall_at_5", "mrr"):
            if float(result[metric]) < float(baseline[metric]) - args.max_drop:
                print(
                    f"ERROR: {metric} regressed from {baseline[metric]} to {result[metric]} "
                    f"(max allowed drop {args.max_drop})",
                    file=sys.stderr,
                )
                return 1
        print(f"OK: eval gate passed (recall@5={result['recall_at_5']}, mrr={result['mrr']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

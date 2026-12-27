"""Evaluate deterministic JEV on the labelled decision set and report metrics."""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from pathlib import Path

from memory_engine.decision.jev import JEV
from memory_engine.formation.candidate import CandidateBuilder
from memory_engine.formation.ingestion import ExperienceIngestor
from memory_engine.kernel.ids import EvidenceId, MemoryId
from memory_engine.kernel.models import Memory, MemoryType

ROOT = Path(__file__).resolve().parents[1]
DATASET = ROOT / "evaluation" / "jev_labelled_set.json"


def run_eval(dataset_path: Path = DATASET) -> dict[str, object]:
    data = json.loads(dataset_path.read_text(encoding="utf-8"))
    jev = JEV()
    ingestor = ExperienceIngestor()
    builder = CandidateBuilder()

    matrix: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    tp = Counter()
    fp = Counter()
    fn = Counter()
    rows = []

    for case in data["cases"]:
        existing = tuple(
            Memory(
                memory_id=MemoryId.new(),
                content=txt,
                memory_type=MemoryType.SEMANTIC,
                evidence_ids=(EvidenceId.new(),),
                scope="user",
                confidence=0.9,
            )
            for txt in case["existing"]
        )
        cand = builder.build(ingestor.ingest(case["candidate"], scope="user"))
        dec = jev.evaluate(cand, existing)
        pred = dec.action.value
        exp = case["expected"]
        matrix[exp][pred] += 1
        if pred == exp:
            tp[exp] += 1
        else:
            fp[pred] += 1
            fn[exp] += 1
        rows.append({"id": case["id"], "category": case["category"], "expected": exp, "predicted": pred, "reason": dec.reason})

    labels = sorted({r["expected"] for r in rows} | {r["predicted"] for r in rows})
    per_action: dict[str, dict[str, float]] = {}
    for lbl in labels:
        p = tp[lbl] / max(tp[lbl] + fp[lbl], 1)
        r = tp[lbl] / max(tp[lbl] + fn[lbl], 1)
        per_action[lbl] = {"precision": round(p, 3), "recall": round(r, 3), "tp": tp[lbl], "fp": fp[lbl], "fn": fn[lbl]}

    total = len(rows)
    correct = sum(1 for r in rows if r["expected"] == r["predicted"])
    return {
        "dataset_version": data["version"],
        "total": total,
        "correct": correct,
        "accuracy": round(correct / max(total, 1), 3),
        "per_action": per_action,
        "confusion_matrix": {k: dict(v) for k, v in sorted(matrix.items())},
        "misfires": [r for r in rows if r["expected"] != r["predicted"]],
    }


def main() -> int:
    result = run_eval()
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

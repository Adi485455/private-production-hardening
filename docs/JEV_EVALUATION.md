# JEV Decision Evaluation (`evaluation/jev_labelled_set.json` v1.0)

Run: `.venv/bin/python -m evaluation.eval_jev` (`25` labelled cases across 5 categories: `paraphrase`, `correction`, `supersede`, `true_conflict`, `state_change`).

## Before vs. After Tightening Rules (`src/memory_engine/decision/jev.py`)
| Action | Precision (Before → After) | Recall (Before → After) | Notes |
| --- | --- | --- | --- |
| `conflict` | `1.0 → 1.0` | `0.8 → 1.0` (`4/5 → 5/5`) | Fixed `f4` (`"enjoy"` vs `"hate"`) via `" hate "` / `" dislike "` markers |
| `update` | `1.0 → 1.0` | `1.0 → 1.0` (`5/5`) | All explicit corrections matched |
| `supersede` | `1.0 → 1.0` | `0.6 → 0.6` (`6/10`) | Remaining 4 (`s3`, `s5`, `t2`, `t5`) fall below the `0.20` Jaccard overlap gate (not lowered to avoid false positives) |
| `ignore` (paraphrase) | `0.0 → 0.0` | `0.0 → 0.0` (`0/5`) | Heuristic token JEV does not detect semantic paraphrases without embeddings |
| **Overall accuracy** | **`15/25 (60.0%) → 16/25 (64.0%)`** | — | Zero false-positive mutations (`precision=1.0` on `update`, `supersede`, `conflict`) |

## Confusion Matrix (After)
| Expected \ Predicted | `conflict` | `store` | `supersede` | `update` |
| --- | ---: | ---: | ---: | ---: |
| `conflict` (`5`) | **5** | 0 | 0 | 0 |
| `ignore` (`5`) | 0 | 5 | 0 | 0 |
| `supersede` (`10`) | 0 | 4 | **6** | 0 |
| `update` (`5`) | 0 | 0 | 0 | **5** |

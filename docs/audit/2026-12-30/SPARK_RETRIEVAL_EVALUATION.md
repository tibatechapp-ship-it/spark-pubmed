# SPARK — Retrieval & Evaluation Methodology Audit

- **Base Commit:** `a503d59` (`main`)
- **Audit Branch:** `audit/full-engineering-review-2026-12-30`

## 1. Frozen Official Baseline Results **[PRIOR-ARTIFACT]**

### A. TREC CDS 2015 Full PMC OA Snapshot (`733,328` official NXML, `30` topics, `37,807` qrels, depth `1000`, `ir-measures 0.4.3` verified `match: true`, GitHub Actions run `52427678905`)
Source: `docs/e0/results/trec-cds-2015-pmc-full/metrics-{and,or}.json`

| Arm | `nDCG@10` | `MRR@10` | `P@5` | `Recall@100` | Search Time |
|---|---:|---:|---:|---:|---:|
| Strict `AND` | `0.01197` | `0.03333` | `0.020` | `0.000295` | `19 s` (+1,056 s gate) |
| Relaxed `OR` | **`0.28598`** | **`0.54893`** | **`0.380`** | **`0.131106`** | **`8,844 s` (~295 s/q)** (+1,282 s gate) |

> **Metric-Comparability Warning:** Official TREC CDS 2015 literature reports **`infNDCG`** (WSU-IR: `0.2928`; LIST: `0.2894`), whereas SPARK reports **`nDCG@10`** (`0.28598`). These metrics are **NOT directly comparable** without computing `infNDCG` via `trec_eval`/`sample_eval`.

### B. TREC CDS PMC Mapped Subset (`45,383` PMID-mapped articles)
Source: `docs/e0/results/trec-cds-pmc-mapped/summary.json`
- `unicode61-and` & `unicode61-narrow` & `porter-and`: **`0.0` across all metrics** (0/30 topics with results on CDS 2015).
- `unicode61-or` (CDS 2015): `nDCG@10 = 0.1695`, `MRR@10 = 0.4297`, `P@5 = 0.2533`, `Recall@100 = 0.0712`.
- `porter-or` (prior summary): `nDCG@10 = 0.1819 / MRR@10 = 0.4691 / R@100 = 0.0784` (2015); `0.1848 / 0.5630 / 0.1147` (2016).

### C. E0 Anchor Pilot (`docs/e0/runs/2026-12-27-e1-or-relax-r2/bootstrap_ci.json`)
- `mrr@10 = 0.50347` (95% CI `0.39058–0.61841`, 10,000 resamples, seed `20261227`).
- `pooled_recall_at_100 = 1.0` (**anchor-only pool bias — NOT corpus-wide recall**).
- **Invalidated run:** `docs/e0/results/e0-fulljudged-2026-12-26/` is explicitly marked **`INVALID.md`** because PMCIDs were fetched from PubMed as PMIDs. Never cite its quality figures.

## 2. Verified Methodology & Retrieval Weaknesses

1. **Statistical Test (`src/spark/evaluation.py:189-193`, D-08):** `compare_runs()` uses uncentered bootstrap sign-crossing (`sum(m <= 0.0)`), rather than a centered paired bootstrap or paired randomization test. Binary relevance only (no graded `0/1/2` gain); reuses `mrr_cutoff` for `Precision@k`; does not check `per_query` mean equals top-level summary. Identical-run sanity check returns `delta=0.0, p_value=1.0, significant=False` **[LOCAL-VERIFIED]**.
2. **MeSH Expansion (`src/spark/mesh.py:179-223`, D-07):** Exact full-query match only. Verified: `"Heart Failure"` → `("Heart Failure" OR "Cardiac Failure" OR "Myocardial Failure")`, while `"heart failure mortality"` falls back silently to `"heart" "failure" "mortality"` (strict AND) **[LOCAL-VERIFIED]**. `tree_numbers_json` is persisted but unused; no qualifiers, SCRs, or deprecated-term remapping.
3. **No Integrated Hybrid Pipeline (D-10):** `semantic.py`, `vector_index.py`, and `rerank.py` are standalone optional adapters; `retrieval.py` only performs lexical BM25 + optional exact MeSH expansion.
4. **Human Validation Missing (G-040, D-18):** Zero signed independent human judgments in `docs/e0/signoff/`.

## 3. Recommended Retrieval Upgrade Path (Prioritized)
1. Compute official `infNDCG` / `infAP` on the frozen 733k PMC runfile to establish true parity with TREC CDS 2015 baselines.
2. Add multi-span phrase/token MeSH entity matching + tree-number hierarchical expansion (`tree_numbers_json`) compatible with `OR`/`narrow` modes.
3. Wire an optional, offline-first hybrid pipeline (`SegmentIndex` BM25 + MedCPT bi-encoder/FAISS → RRF → CrossEncoder reranker → exact quote provenance) behind explicit CLI/API flags.
4. Add centered paired randomization p-value option + graded gain `0/1/2` verification in `evaluation.py` without altering frozen baseline outputs.

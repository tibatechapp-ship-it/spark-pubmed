# ADR-0004 — Adopt E1 OR-relaxed matching as the default query policy

**Date:** 2026-12-27
**Status:** Proposed — merging the implementing PR constitutes owner acceptance.
**Supersedes default behaviour only:** the frozen strict-AND baseline remains reachable byte-identically via `match_mode="and"`.

## Context

The e0-v1 pilot (50 queries, 96 anchors; frozen pending independent sign-off)
measured the strict implicit-AND baseline at MRR@10 = 0.04 with 39/50 queries
returning zero results. The frozen diagnosis (`docs/e0/diagnosis/`) attributes
the failures to the hard token conjunction (21 queries with no single killer
token, 18 with one) under a tokenizer without stemming.

Two pre-registered relaxation experiments were measured on the same frozen
set with bootstrap CIs (seed 20261227, 10,000 resamples) and per-query,
per-metric, per-judgment-policy regression reports:

| Arm | MRR@10 [CI95] | Macro Recall@100 [CI95] | Zero-result queries | Regression events |
|---|---|---|---|---|
| baseline AND | 0.04 | — | 39/50 | — |
| E1 OR-relaxed (`e1-or-relax`) | 0.5035 [0.3906, 0.6184] | 1.00 [1.00, 1.00] | 0/50 | 1 |
| E4 generic-narrow | 0.083 [0.020, 0.163] | 0.07 [0.02, 0.14] | 21/50 | 0 |

Correction (2026-12-29): the E1 row previously cited 0.463 [0.350, 0.578] and
0.96 [0.90, 1.00], which matched a stale `bootstrap_ci.json` whose point
estimate corresponds to no committed ranking artifact. The figures above were
regenerated from the frozen per-query artifacts (`per_query_comparison.json`,
seed 20261227, 10,000 resamples) and verified by recomputing MRR@10 directly
from `rankings_e1_or.json` against `judgments_labels.json`. The disclosed
regression event is unchanged: e0q018, P@10 under `unjudged_excluded`,
1.0 → 0.5.

Naming correction (2026-12-30): the frozen E1/E4 Recall@100 aggregates quoted
in this ADR were computed as the unweighted per-query mean. Before the metric
naming fix (review defect 3) that value was reported under the key
`pooled_recall`; current code reports it as `macro_recall` and adds a true
`pooled_recall` with the pooled denominator. Every number below is unchanged —
only the label is corrected, and the frozen artifacts are untouched.

The single E1 regression event is e0q018 under the `unjudged_excluded` P@10
policy (1.0 → 0.5); MRR@10 and macro Recall@100 are U-invariant and show no
regression. The event is disclosed, not suppressed.

## Decision

1. `spark.retrieval.search` and `spark search` default to the E1 OR-relaxed
   policy. `match_mode=None` resolves to `"or"`, except with `mesh_expand`,
   where it resolves to `"and"` (MeSH expansion builds its own OR expression).
2. Explicit `"and"` reproduces the frozen baseline byte-identically; explicit
   `"narrow"` (E4) is exposed in the CLI for completeness but is NOT adopted.
3. All fail-closed guards are unchanged: quoting/escaping, size caps, unknown
   modes rejected, read-only connections, mesh/mode conflict rejected.

## Consequences

- Default recall rises sharply on the pilot; precision trade-offs are bounded
  by BM25 ranking over the OR expression and remain measurable.
- E0 independence is preserved: no further tuning on e0-v1. Any later
  experiment (stemming, phrase boosts, field weights, semantic channels) must
  be measured on a NEW sealed holdout before adoption.
- Full-corpus quality remains unclaimed until Stage 3 measurements exist.

## Acceptance gate

Owner merges the implementing PR after CI is green on the full matrix.
Independent E0 sign-off remains a separate, human gate on the freeze manifest.

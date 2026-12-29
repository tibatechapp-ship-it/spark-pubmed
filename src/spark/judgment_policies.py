"""Judgment-policy aware scoring for E0 experiments (review fix #1, #2, #3).

E0 judgments carry three labels: ``R`` (relevant), ``N`` (non-relevant), and
``U`` (unadjudicated / undetermined). Collapsing ``U`` into ``N`` silently
turns an incomplete adjudication into evidence of *non*-relevance and biases
every binary precision/nDCG figure. This module makes the unjudged-handling
policy explicit and measurable instead of implicit:

* ``strict``            -- R=1, N=0, U=0 (run r1 policy; U scored as non-relevant)
* ``unjudged_excluded`` -- R=1, N=0, U documents are removed from the ranking
  before scoring (unknown documents contribute neither hits nor misses)
* ``optimistic``        -- R=1, N=0, U=1 (U treated as relevant; upper bound)

MRR@10 and pooled Recall@100 in :mod:`spark.evaluation` are R-only by
construction, therefore U-invariant; the policies here apply to the binary
nDCG@10 / P@10 family only. The strict policy reproduces the committed r1
binary figures exactly so the refactor is provably interpretation-neutral for
previously published numbers.
"""
from __future__ import annotations

import math
from collections.abc import Mapping, Sequence

POLICIES: tuple[str, ...] = ("strict", "unjudged_excluded", "optimistic")

POLICY_DEFINITIONS: dict[str, str] = {
    "strict": "R=1, N=0, U=0 (r1 policy; unadjudicated scored as non-relevant)",
    "unjudged_excluded": (
        "R=1, N=0, U removed from the ranking before scoring; P@10 denominator "
        "is the number of adjudicated (R or N) documents inside the top-10"
    ),
    "optimistic": "R=1, N=0, U=1 (unadjudicated scored as relevant; upper bound)",
}


def _grades(qrels: Mapping[str, str], policy: str) -> dict[str, int]:
    if policy not in POLICIES:
        raise ValueError(f"unknown judgment policy: {policy!r}")
    if policy == "optimistic":
        return {doc: (1 if label in {"R", "U"} else 0) for doc, label in qrels.items()}
    return {doc: (1 if label == "R" else 0) for doc, label in qrels.items()}


def _dcg(gains: Sequence[float]) -> float:
    return sum(gain / math.log2(position + 1) for position, gain in enumerate(gains, start=1))


def evaluate_policy(
    rankings: Mapping[str, Sequence[str]],
    qrels: Mapping[str, Mapping[str, str]],
    policy: str,
    *,
    cutoff: int = 10,
) -> dict[str, object]:
    """Score nDCG@cutoff and P@cutoff under one explicit judgment policy.

    Returns pooled metrics plus per-query records. For ``unjudged_excluded``,
    a query with zero adjudicated documents inside its top-``cutoff`` has an
    undefined P@cutoff; its per-query value is ``None`` and it is excluded
    from the pooled mean (counted in ``p10_undefined_query_count``). U/N/R
    structural counters are policy-independent and always reported.
    """
    if policy not in POLICIES:
        raise ValueError(f"unknown judgment policy: {policy!r}")
    if cutoff < 1:
        raise ValueError("cutoff must be positive")
    if set(rankings) != set(qrels):
        raise ValueError("rankings and qrels must cover the same query set")

    per_query: dict[str, dict[str, float | int | None]] = {}
    ndcgs: list[float] = []
    p10_values: list[float] = []
    undefined_p10 = 0
    u_in_top_total = 0
    unjudged_in_top_total = 0

    for query_id in sorted(rankings):
        ranked = list(rankings[query_id])
        labels = qrels[query_id]
        u_set = {doc for doc, label in labels.items() if label == "U"}
        top = ranked[:cutoff]
        judged_in_top = sum(1 for doc in top if doc in labels)
        unjudged_in_top = len(top) - judged_in_top
        u_in_top = sum(1 for doc in top if doc in u_set)
        unjudged_in_top_total += unjudged_in_top
        u_in_top_total += u_in_top

        if policy == "unjudged_excluded":
            scored_ranked = [doc for doc in ranked if doc not in u_set][:cutoff]
            judged_grades = {
                doc: (1 if labels[doc] == "R" else 0)
                for doc in labels
                if doc not in u_set
            }
        else:
            scored_ranked = top
            judged_grades = _grades(labels, policy)

        gains = [judged_grades.get(doc, 0) for doc in scored_ranked]
        ideal = sorted(judged_grades.values(), reverse=True)[:cutoff]
        ndcg = _dcg(gains) / _dcg(ideal) if any(ideal) else 0.0

        p10: float | None
        if policy == "unjudged_excluded":
            denominator = sum(1 for doc in scored_ranked if doc in labels)
            if denominator == 0:
                p10 = None
                undefined_p10 += 1
            else:
                relevant_count = sum(
                    1 for doc in scored_ranked if judged_grades.get(doc, 0) == 1
                )
                p10 = relevant_count / denominator
        else:
            p10 = sum(1 for doc in scored_ranked if judged_grades.get(doc, 0) == 1) / cutoff

        if p10 is not None:
            p10_values.append(p10)
        ndcgs.append(ndcg)
        per_query[query_id] = {
            "ndcg": ndcg,
            "p10": p10,
            "judged_in_top10": judged_in_top,
            "unjudged_in_top10": unjudged_in_top,
            "u_in_top10": u_in_top,
        }

    ndcg_mean = sum(ndcgs) / len(ndcgs)
    p_mean = sum(p10_values) / len(p10_values) if p10_values else None
    result: dict[str, object] = {
        "policy": policy,
        "cutoff": cutoff,
        f"ndcg@{cutoff}": ndcg_mean,
        f"p@{cutoff}": p_mean,
        "p10_defined_query_count": len(p10_values),
        "p10_undefined_query_count": undefined_p10,
        "u_in_top10_total": u_in_top_total,
        "unjudged_in_top10_total": unjudged_in_top_total,
        "per_query": per_query,
    }
    return result


def detect_regressions(
    baseline_per_query: Mapping[str, Mapping[str, object]],
    arm_per_query: Mapping[str, Mapping[str, object]],
    metric_keys: Mapping[str, str],
) -> list[dict[str, object]]:
    """List every query whose arm value strictly decreases versus baseline.

    ``metric_keys`` maps a reported metric name to its per-query key. The
    result names the metric explicitly so the non-regression claim can be
    scoped metric-by-metric instead of silently covering only MRR/Recall.
    """
    regressions: list[dict[str, object]] = []
    for metric_name, key in metric_keys.items():
        for query_id in sorted(baseline_per_query):
            before = baseline_per_query[query_id][key]
            after = arm_per_query[query_id][key]
            if before is None or after is None:
                continue  # undefined under this policy; never counted as regression
            if after < before:  # type: ignore[operator]
                regressions.append(
                    {
                        "query_id": query_id,
                        "metric": metric_name,
                        "baseline": before,
                        "arm": after,
                        "delta": after - before,  # type: ignore[operator]
                    }
                )
    return regressions

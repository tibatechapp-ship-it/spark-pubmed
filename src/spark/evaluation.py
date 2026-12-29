"""Deterministic evaluation metrics for frozen SPARK record-retrieval runs."""
from __future__ import annotations

import math
import random
from collections.abc import Mapping, Sequence
from typing import Literal

Judgment = Literal["R", "N", "U"]


def evaluate_run(
    rankings: Mapping[str, Sequence[str]],
    judgments: Mapping[str, Mapping[str, Judgment]],
    *,
    mrr_cutoff: int = 10,
    recall_cutoff: int = 100,
    ndcg_cutoff: int = 10,
    require_topn_coverage: bool = False,
) -> dict[str, object]:
    """Evaluate rankings against adjudicated record-level judgments.

    MRR includes every eligible query in its denominator. Pooled recall is
    calculated per query over all adjudicated relevant records in that query's
    frozen pool; U judgments are excluded from both relevant counts.

    Coverage reporting follows the E0 protocol (sections 4 and 6): pool depth,
    per-label counts, result counts, and the number of top-N retrieved records
    that carry no adjudicated judgment. Such records never become relevant; with
    ``require_topn_coverage`` the run fails closed instead of scoring over an
    under-judged coverage window.
    """
    if not rankings or set(rankings) != set(judgments):
        raise ValueError("rankings and judgments must contain the same non-empty query set")
    if mrr_cutoff < 1 or recall_cutoff < 1 or ndcg_cutoff < 1:
        raise ValueError("metric cutoffs must be positive")

    per_query: dict[str, dict[str, float | int]] = {}
    reciprocal_ranks: list[float] = []
    recalls: list[float] = []
    ndcgs: list[float] = []
    precisions: list[float] = []
    zero_result_count = 0
    unjudged_in_topn_total = 0

    for query_id in sorted(rankings):
        ranked = list(rankings[query_id])
        if any(
            not isinstance(pmid, str) or not pmid or pmid != pmid.strip()
            for pmid in ranked
        ):
            raise ValueError(f"ranking for {query_id!r} contains invalid PMIDs")
        if len(ranked) != len(set(ranked)):
            raise ValueError(f"ranking for {query_id!r} contains duplicate PMIDs")

        qrels = judgments[query_id]
        if not qrels:
            raise ValueError(f"query {query_id!r} has no adjudicated pool")
        if any(
            not isinstance(pmid, str) or not pmid or pmid != pmid.strip()
            for pmid in qrels
        ):
            raise ValueError(f"judgments for {query_id!r} contain invalid PMIDs")
        invalid = {label for label in qrels.values() if label not in {"R", "N", "U"}}
        if invalid:
            raise ValueError(f"query {query_id!r} has invalid labels: {sorted(invalid)}")

        relevant = {pmid for pmid, label in qrels.items() if label == "R"}
        if not relevant:
            raise ValueError(f"query {query_id!r} has no adjudicated relevant records")

        topn = ranked[:recall_cutoff]
        unjudged_in_topn = sum(1 for pmid in topn if pmid not in qrels)
        if require_topn_coverage and unjudged_in_topn:
            raise ValueError(
                f"query {query_id!r} has {unjudged_in_topn} unjudged record(s) inside the "
                f"top {recall_cutoff} coverage window"
            )

        first_relevant_rank = next(
            (
                rank
                for rank, pmid in enumerate(ranked[:mrr_cutoff], start=1)
                if qrels.get(pmid) == "R"
            ),
            0,
        )
        reciprocal_rank = 1.0 / first_relevant_rank if first_relevant_rank else 0.0
        retrieved_relevant = len(set(topn) & relevant)
        recall = retrieved_relevant / len(relevant)

        dcg = sum(
            1.0 / math.log2(rank + 1)
            for rank, pmid in enumerate(ranked[:ndcg_cutoff], start=1)
            if qrels.get(pmid) == "R"
        )
        ideal_hits = min(len(relevant), ndcg_cutoff)
        idcg = sum(1.0 / math.log2(rank + 1) for rank in range(1, ideal_hits + 1))
        ndcg = dcg / idcg if idcg > 0 else 0.0
        precision_at_k = (
            sum(1 for pmid in ranked[:mrr_cutoff] if qrels.get(pmid) == "R") / mrr_cutoff
        )
        reciprocal_ranks.append(reciprocal_rank)
        recalls.append(recall)
        ndcgs.append(ndcg)
        precisions.append(precision_at_k)
        if not ranked:
            zero_result_count += 1
        unjudged_in_topn_total += unjudged_in_topn
        per_query[query_id] = {
            "first_relevant_rank": first_relevant_rank,
            "mrr": reciprocal_rank,
            "result_count": len(ranked),
            "pool_depth": len(qrels),
            "r_count": sum(1 for label in qrels.values() if label == "R"),
            "n_count": sum(1 for label in qrels.values() if label == "N"),
            "u_count": sum(1 for label in qrels.values() if label == "U"),
            "relevant_in_pool": len(relevant),
            "retrieved_relevant": retrieved_relevant,
            "pooled_recall": recall,
            "ndcg": ndcg,
            "precision_at_mrr_cutoff": precision_at_k,
            "unjudged_in_topn": unjudged_in_topn,
        }

    macro_recall = sum(recalls) / len(recalls)
    total_retrieved_relevant = sum(
        int(entry["retrieved_relevant"]) for entry in per_query.values()
    )
    total_relevant_in_pool = sum(
        int(entry["relevant_in_pool"]) for entry in per_query.values()
    )
    micro_recall = (
        total_retrieved_relevant / total_relevant_in_pool if total_relevant_in_pool else 0.0
    )
    return {
        "query_count": len(per_query),
        "judged_queries": len(per_query),
        "mrr_cutoff": mrr_cutoff,
        "recall_cutoff": recall_cutoff,
        "ndcg_cutoff": ndcg_cutoff,
        "mrr": sum(reciprocal_ranks) / len(reciprocal_ranks),
        "pooled_recall": macro_recall,
        "macro_recall": macro_recall,
        "micro_recall": micro_recall,
        "total_retrieved_relevant": total_retrieved_relevant,
        "total_relevant_in_pool": total_relevant_in_pool,
        "ndcg": sum(ndcgs) / len(ndcgs),
        "precision_at_mrr_cutoff": sum(precisions) / len(precisions),
        "zero_result_count": zero_result_count,
        "unjudged_in_topn_total": unjudged_in_topn_total,
        "per_query": per_query,
    }


def compare_runs(
    baseline_eval: Mapping[str, object],
    candidate_eval: Mapping[str, object],
    *,
    metric: str = "mrr",
    n_resamples: int = 2000,
    seed: int = 42,
) -> dict[str, object]:
    """Compare two ``evaluate_run`` outputs using deterministic paired bootstrap."""
    if metric not in {"mrr", "pooled_recall", "macro_recall", "ndcg", "precision_at_mrr_cutoff"}:
        raise ValueError(
            "metric must be one of 'mrr', 'pooled_recall', 'macro_recall', "
            "'ndcg', 'precision_at_mrr_cutoff'"
        )
    if n_resamples < 100:
        raise ValueError("n_resamples must be at least 100")
    for cutoff_key in ("mrr_cutoff", "recall_cutoff", "ndcg_cutoff"):
        if (
            cutoff_key in baseline_eval
            and cutoff_key in candidate_eval
            and baseline_eval[cutoff_key] != candidate_eval[cutoff_key]
        ):
            raise ValueError(
                f"cutoff mismatch for {cutoff_key}: "
                f"{baseline_eval[cutoff_key]} != {candidate_eval[cutoff_key]}"
            )
    base_pq = baseline_eval.get("per_query")
    cand_pq = candidate_eval.get("per_query")
    if not isinstance(base_pq, Mapping) or not isinstance(cand_pq, Mapping):
        raise ValueError("both evaluation reports must contain 'per_query'")
    qids = sorted(base_pq)
    if not qids or set(qids) != set(cand_pq):
        raise ValueError("baseline and candidate evaluations must share the same query set")

    pq_metric = "pooled_recall" if metric == "macro_recall" else metric
    diffs: list[float] = []
    wins = losses = ties = 0
    for qid in qids:
        b_val = float(base_pq[qid][pq_metric])
        c_val = float(cand_pq[qid][pq_metric])
        diff = c_val - b_val
        diffs.append(diff)
        if diff > 1e-12:
            wins += 1
        elif diff < -1e-12:
            losses += 1
        else:
            ties += 1

    n = len(diffs)
    observed = sum(diffs) / n
    rng = random.Random(seed)
    boot_means: list[float] = []
    for _ in range(n_resamples):
        sample_mean = sum(diffs[rng.randrange(n)] for _ in range(n)) / n
        boot_means.append(sample_mean)
    boot_means.sort()
    ci_low = boot_means[int(0.025 * (n_resamples - 1))]
    ci_high = boot_means[int(0.975 * (n_resamples - 1))]
    if observed >= 0:
        p_one_sided = (sum(1 for m in boot_means if m <= 0.0) + 1) / (n_resamples + 1)
    else:
        p_one_sided = (sum(1 for m in boot_means if m >= 0.0) + 1) / (n_resamples + 1)
    p_two_sided = min(1.0, 2.0 * p_one_sided)
    return {
        "metric": metric,
        "query_count": n,
        "baseline_mean": float(baseline_eval[metric]),
        "candidate_mean": float(candidate_eval[metric]),
        "delta": observed,
        "ci_95_low": ci_low,
        "ci_95_high": ci_high,
        "p_value": p_two_sided,
        "significant": ci_low > 0.0 or ci_high < 0.0,
        "wins": wins,
        "losses": losses,
        "ties": ties,
        "n_resamples": n_resamples,
        "seed": seed,
    }

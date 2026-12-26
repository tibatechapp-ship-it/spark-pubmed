"""Deterministic evaluation metrics for frozen SPARK record-retrieval runs."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Literal

Judgment = Literal["R", "N", "U"]


def evaluate_run(
    rankings: Mapping[str, Sequence[str]],
    judgments: Mapping[str, Mapping[str, Judgment]],
    *,
    mrr_cutoff: int = 10,
    recall_cutoff: int = 100,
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
    if mrr_cutoff < 1 or recall_cutoff < 1:
        raise ValueError("metric cutoffs must be positive")

    per_query: dict[str, dict[str, float | int]] = {}
    reciprocal_ranks: list[float] = []
    recalls: list[float] = []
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

        reciprocal_ranks.append(reciprocal_rank)
        recalls.append(recall)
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
            "unjudged_in_topn": unjudged_in_topn,
        }

    return {
        "query_count": len(per_query),
        "judged_queries": len(per_query),
        "mrr_cutoff": mrr_cutoff,
        "recall_cutoff": recall_cutoff,
        "mrr": sum(reciprocal_ranks) / len(reciprocal_ranks),
        "pooled_recall": sum(recalls) / len(recalls),
        "zero_result_count": zero_result_count,
        "unjudged_in_topn_total": unjudged_in_topn_total,
        "per_query": per_query,
    }

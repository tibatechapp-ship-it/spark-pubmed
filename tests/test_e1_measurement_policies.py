"""Judgment-policy measurement contracts (review fixes #1, #2, #3 on PR #21).

The unjudged (U) label must never be silently collapsed into N. Every binary
metric the E1 experiment reports must be evaluated under an explicit
unjudged-handling policy, the strict policy must reproduce the legacy binary
scoring path, and regression detection must span every reported metric.
"""
from __future__ import annotations

import unittest

from spark.eval_harness import evaluate_trec_run
from spark.judgment_policies import (
    POLICIES,
    detect_regressions,
    evaluate_policy,
)

RANKINGS = {
    "q1": ["d1", "d2", "d3", "d4", "d5"],
    "q2": ["d9", "d8", "d7"],
}
QRELS = {
    # d1 is unadjudicated at rank 1; d3 and d7 are relevant; d2 non-relevant.
    "q1": {"d1": "U", "d2": "N", "d3": "R", "d7": "R"},
    "q2": {"d9": "R", "d8": "N", "d7": "R"},
}
BINARY_QRELS = {
    qid: {doc: (1 if label == "R" else 0) for doc, label in labels.items()}
    for qid, labels in QRELS.items()
}


class TestPolicySemantics(unittest.TestCase):
    def test_strict_treats_u_as_non_relevant(self) -> None:
        result = evaluate_policy(RANKINGS, QRELS, "strict")
        # q1: only d3 hits within a 10-doc cutoff -> 1/10; q2: d9 + d7 -> 2/10
        self.assertEqual(result["per_query"]["q1"]["p10"], 0.1)
        self.assertAlmostEqual(result["p@10"], 0.15, places=12)
        self.assertTrue(result["ndcg@10"] > 0)

    def test_strict_equals_legacy_binary_scoring(self) -> None:
        strict = evaluate_policy(RANKINGS, QRELS, "strict")
        legacy = evaluate_trec_run(
            RANKINGS, BINARY_QRELS, ndcg_cutoff=10, mrr_cutoff=10, precision_cutoff=10
        )
        self.assertAlmostEqual(strict["ndcg@10"], legacy["ndcg@10"], places=12)
        self.assertAlmostEqual(strict["p@10"], legacy["p@10"], places=12)

    def test_unjudged_excluded_removes_u_from_ranking(self) -> None:
        result = evaluate_policy(RANKINGS, QRELS, "unjudged_excluded")
        pq1 = result["per_query"]["q1"]
        # q1 top-10 after filtering d1(U): [d2, d3, d4, d5]; adjudicated (R/N) = d2, d3.
        self.assertEqual(pq1["p10"], 0.5)
        self.assertEqual(pq1["judged_in_top10"], 3)  # d1(U), d2(N), d3(R) all carry a label
        self.assertEqual(pq1["u_in_top10"], 1)

    def test_unjudged_excluded_p10_undefined_without_judged_docs(self) -> None:
        rankings = {"q1": ["d1", "d4"], "q2": ["d9"]}
        result = evaluate_policy(rankings, QRELS, "unjudged_excluded")
        # q1 filtered: [d4] only -- zero adjudicated documents inside top-10
        self.assertIsNone(result["per_query"]["q1"]["p10"])
        self.assertEqual(result["p10_undefined_query_count"], 1)
        self.assertEqual(result["p10_defined_query_count"], 1)
        # pooled mean excludes the undefined query entirely
        self.assertAlmostEqual(result["p@10"], 1.0, places=12)

    def test_optimistic_counts_u_as_relevant(self) -> None:
        result = evaluate_policy(RANKINGS, QRELS, "optimistic")
        self.assertEqual(result["per_query"]["q1"]["p10"], 0.2)  # d1(U) + d3(R)
        self.assertTrue(result["p@10"] > evaluate_policy(RANKINGS, QRELS, "strict")["p@10"])

    def test_policies_agree_on_ndcg_when_no_unjudged_labels(self) -> None:
        rankings = {"q2": RANKINGS["q2"]}
        judged_only = {"q2": QRELS["q2"]}
        results = [evaluate_policy(rankings, judged_only, p) for p in POLICIES]
        first = results[0]
        for other in results[1:]:
            # without U documents, nDCG is identical under every policy
            self.assertEqual(first["ndcg@10"], other["ndcg@10"])
        # strict and optimistic share the fixed-cutoff P@10 denominator
        self.assertEqual(results[0]["p@10"], results[2]["p@10"])
        # unjudged_excluded P@10 uses the judged-only denominator by design:
        # 2 hits (d9, d7) over 3 adjudicated docs in the ranking
        self.assertAlmostEqual(results[1]["p@10"], 2 / 3, places=12)

    def test_unknown_policy_fails_closed(self) -> None:
        with self.assertRaises(ValueError):
            evaluate_policy(RANKINGS, QRELS, "hand_waving")

    def test_structural_counters_are_policy_independent(self) -> None:
        strict = evaluate_policy(RANKINGS, QRELS, "strict")
        optimistic = evaluate_policy(RANKINGS, QRELS, "optimistic")
        for policy_result in (strict, optimistic):
            self.assertEqual(policy_result["u_in_top10_total"], 1)
            self.assertEqual(policy_result["unjudged_in_top10_total"], 2)  # q1: d4, d5
        self.assertEqual(strict["per_query"]["q1"]["unjudged_in_top10"], 2)


class TestRegressionDetection(unittest.TestCase):
    def test_detection_spans_precision_and_ndcg(self) -> None:
        baseline = {
            "q1": {"mrr": 1.0, "ndcg": 0.9, "p10": 0.5},
            "q2": {"mrr": 0.5, "ndcg": 0.8, "p10": 0.4},
        }
        arm = {
            "q1": {"mrr": 1.0, "ndcg": 0.2, "p10": 0.1},  # MRR flat, binary metrics drop
            "q2": {"mrr": 0.5, "ndcg": 0.9, "p10": 0.5},
        }
        events = detect_regressions(
            baseline, arm, {"ndcg@10[strict]": "ndcg", "p@10[strict]": "p10", "mrr@10": "mrr"}
        )
        self.assertEqual({event["metric"] for event in events}, {"ndcg@10[strict]", "p@10[strict]"})
        self.assertEqual([event["query_id"] for event in events], ["q1", "q1"])

    def test_equal_values_are_not_regressions(self) -> None:
        baseline = {"q1": {"p10": 0.5}}
        arm = {"q1": {"p10": 0.5}}
        self.assertEqual(detect_regressions(baseline, arm, {"p@10": "p10"}), [])

    def test_undefined_metrics_are_skipped_not_counted(self) -> None:
        baseline = {"q1": {"p10": None}, "q2": {"p10": 0.4}}
        arm = {"q1": {"p10": 0.9}, "q2": {"p10": 0.1}}
        events = detect_regressions(baseline, arm, {"p@10[unjudged_excluded]": "p10"})
        self.assertEqual([event["query_id"] for event in events], ["q2"])


if __name__ == "__main__":
    unittest.main()

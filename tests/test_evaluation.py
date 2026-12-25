"""Regression tests for SPARK's frozen-evaluation metric contract."""
from __future__ import annotations

import unittest

from spark.evaluation import evaluate_run


class TestEvaluationMetrics(unittest.TestCase):
    def test_mrr_uses_all_eligible_queries_in_denominator(self) -> None:
        result = evaluate_run(
            {"q1": ["r1"], "q2": ["n2", "r2"]},
            {"q1": {"r1": "R"}, "q2": {"n2": "N", "r2": "R"}},
        )
        self.assertEqual(result["mrr"], 0.75)
        self.assertEqual(result["query_count"], 2)

    def test_unjudged_records_do_not_become_relevant(self) -> None:
        result = evaluate_run(
            {"q1": ["u1", "r1"]},
            {"q1": {"u1": "U", "r1": "R"}},
        )
        self.assertEqual(result["mrr"], 0.5)
        self.assertEqual(result["pooled_recall"], 1.0)

    def test_recall_uses_only_relevant_records_in_frozen_pool(self) -> None:
        result = evaluate_run(
            {"q1": ["r1", "n1"]},
            {"q1": {"r1": "R", "r2": "R", "n1": "N", "u1": "U"}},
            recall_cutoff=2,
        )
        self.assertEqual(result["pooled_recall"], 0.5)
        self.assertEqual(result["per_query"]["q1"]["relevant_in_pool"], 2)

    def test_query_without_relevant_pool_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "no adjudicated relevant"):
            evaluate_run({"q1": ["n1"]}, {"q1": {"n1": "N", "u1": "U"}})

    def test_mismatched_queries_and_duplicate_rankings_are_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "same non-empty query set"):
            evaluate_run({"q1": ["r1"]}, {"q2": {"r1": "R"}})
        with self.assertRaisesRegex(ValueError, "duplicate PMIDs"):
            evaluate_run({"q1": ["r1", "r1"]}, {"q1": {"r1": "R"}})

    def test_non_string_and_whitespace_pmids_are_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "invalid PMIDs"):
            evaluate_run({"q1": [None]}, {"q1": {"r1": "R"}})  # type: ignore[list-item]
        with self.assertRaisesRegex(ValueError, "invalid PMIDs"):
            evaluate_run({"q1": ["r1"]}, {"q1": {" r1 ": "R"}})

    def test_cutoffs_must_be_positive(self) -> None:
        with self.assertRaisesRegex(ValueError, "cutoffs must be positive"):
            evaluate_run({"q1": ["r1"]}, {"q1": {"r1": "R"}}, mrr_cutoff=0)


if __name__ == "__main__":
    unittest.main()

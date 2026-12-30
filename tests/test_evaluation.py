"""Regression tests for SPARK's frozen-evaluation metric contract."""
from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from spark.evaluation import compare_runs, evaluate_run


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
        self.assertEqual(result["macro_recall"], 1.0)
        self.assertEqual(result["pooled_recall"], 1.0)

    def test_recall_uses_only_relevant_records_in_frozen_pool(self) -> None:
        result = evaluate_run(
            {"q1": ["r1", "n1"]},
            {"q1": {"r1": "R", "r2": "R", "n1": "N", "u1": "U"}},
            recall_cutoff=2,
        )
        self.assertEqual(result["macro_recall"], 0.5)
        self.assertEqual(result["pooled_recall"], 0.5)
        self.assertEqual(result["per_query"]["q1"]["recall"], 0.5)
        self.assertEqual(result["per_query"]["q1"]["relevant_in_pool"], 2)

    def test_macro_and_pooled_recall_are_distinct_aggregates(self) -> None:
        result = evaluate_run(
            {"q1": ["r1"], "q2": ["x1", "x2", "x3"]},
            {"q1": {"r1": "R"}, "q2": {"r1": "R", "r2": "R", "r3": "R"}},
            recall_cutoff=3,
        )
        # Per-query recall over each query's own frozen pool.
        self.assertEqual(result["per_query"]["q1"]["recall"], 1.0)
        self.assertEqual(result["per_query"]["q2"]["recall"], 0.0)
        # Macro: every query weighs equally -> (1.0 + 0.0) / 2.
        self.assertAlmostEqual(result["macro_recall"], 0.5)
        # Pooled: 1 retrieved relevant of 4 adjudicated relevant overall.
        self.assertAlmostEqual(result["pooled_recall"], 0.25)

    def test_compare_runs_metric_names_follow_the_renamed_contract(self) -> None:
        run = evaluate_run(
            {"q1": ["r1", "n1"]},
            {"q1": {"r1": "R", "n1": "N"}},
        )
        same = evaluate_run(
            {"q1": ["r1", "n1"]},
            {"q1": {"r1": "R", "n1": "N"}},
        )
        report = compare_runs(run, same, metric="recall", n_resamples=100)
        self.assertEqual(report["metric"], "recall")
        with self.assertRaisesRegex(ValueError, "metric must be one of"):
            compare_runs(run, same, metric="pooled_recall", n_resamples=100)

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


class TestCoverageAndDenominatorReporting(unittest.TestCase):
    def test_unjudged_topn_records_are_reported_not_silently_ignored(self) -> None:
        result = evaluate_run(
            {"q1": ["r1", "x9"]},
            {"q1": {"r1": "R", "n1": "N", "u1": "U"}},
        )
        self.assertEqual(result["pooled_recall"], 1.0)
        self.assertEqual(result["macro_recall"], 1.0)
        entry = result["per_query"]["q1"]
        self.assertEqual(entry["unjudged_in_topn"], 1)
        self.assertEqual(result["unjudged_in_topn_total"], 1)
        self.assertEqual(entry["pool_depth"], 3)
        self.assertEqual(entry["result_count"], 2)
        self.assertEqual((entry["r_count"], entry["n_count"], entry["u_count"]), (1, 1, 1))

    def test_unjudged_topn_records_fail_closed_when_required(self) -> None:
        with self.assertRaisesRegex(ValueError, "unjudged record"):
            evaluate_run(
                {"q1": ["r1", "x9"]},
                {"q1": {"r1": "R", "n1": "N"}},
                require_topn_coverage=True,
            )

    def test_zero_result_query_stays_in_the_mrr_denominator(self) -> None:
        result = evaluate_run(
            {"q1": ["r1"], "q2": []},
            {"q1": {"r1": "R"}, "q2": {"r2": "R"}},
        )
        self.assertAlmostEqual(result["mrr"], 0.5)
        self.assertEqual(result["zero_result_count"], 1)
        self.assertEqual(result["per_query"]["q2"]["result_count"], 0)


class TestEvaluationCliCoverageGate(unittest.TestCase):
    def test_cli_can_fail_closed_on_unjudged_topn_results(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rankings = root / "rankings.json"
            judgments = root / "judgments.json"
            rankings.write_text(json.dumps({"q1": ["r1", "x9"]}), encoding="utf-8")
            judgments.write_text(
                json.dumps({"q1": {"r1": "R", "n1": "N"}}), encoding="utf-8"
            )
            result = subprocess.run(
                [
                    sys.executable, "-m", "spark.cli", "evaluate",
                    "--rankings", str(rankings), "--judgments", str(judgments),
                    "--require-topn-coverage",
                ],
                check=False,
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn("unjudged record", result.stderr)
if __name__ == "__main__":
    unittest.main()

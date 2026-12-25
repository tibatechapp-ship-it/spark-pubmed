"""Tests for interpretable SPARK rank-fusion traces."""
from __future__ import annotations

import unittest

from spark.retrieval import explain_fusion, reciprocal_rank_fusion


class TestFusionTrace(unittest.TestCase):
    def test_trace_scores_match_weighted_rrf(self) -> None:
        channels = {
            "lexical": ["100", "200", "100"],
            "semantic": ["200", "300"],
        }
        weights = {"lexical": 1.5, "semantic": 0.5}
        trace = explain_fusion(channels, k=20, weights=weights)
        compact = reciprocal_rank_fusion(
            [channels["lexical"], channels["semantic"]],
            k=20,
            weights=[weights["lexical"], weights["semantic"]],
        )
        self.assertEqual(
            [(item["pmid"], item["score"]) for item in trace],
            compact,
        )
        first = next(item for item in trace if item["pmid"] == "100")
        self.assertEqual(first["channels"]["lexical"]["rank"], 1)
        self.assertNotIn("semantic", first["channels"])

    def test_invalid_or_incomplete_weights_fail_closed(self) -> None:
        with self.assertRaisesRegex(ValueError, "every channel"):
            explain_fusion({"lexical": ["1"], "semantic": ["2"]}, weights={"lexical": 1.0})
        with self.assertRaises(ValueError):
            explain_fusion({"lexical": ["1"]}, weights={"lexical": True})
        with self.assertRaises(ValueError):
            explain_fusion({"lexical": ["1"]}, weights={"lexical": float("nan")})

    def test_duplicate_ids_count_at_first_position(self) -> None:
        trace = explain_fusion({"lexical": ["A", "A", "B"]}, k=10)
        scores = {item["pmid"]: item["score"] for item in trace}
        self.assertAlmostEqual(scores["A"], 1 / 11)
        self.assertAlmostEqual(scores["B"], 1 / 13)


if __name__ == "__main__":
    unittest.main()

"""Duplicate judgment rows must fail closed across every qrels loader.

The E1 and E0 loaders previously collapsed duplicate (query, document) rows
through dict assignment, silently dropping one adjudication without a trace.
All judgment loaders now reject duplicates with an explicit error, matching
the established contract in the TREC PMC evaluator.
"""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))


class TestE1QrelsDuplicateRejection(unittest.TestCase):
    def _load(self):
        from run_e1_experiment import load_qrels

        return load_qrels

    def test_valid_rows_load(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "qrels.csv"
            path.write_text(
                "query_id,pmid,adjudication_label\nq1,111,R\nq1,222,N\n",
                encoding="utf-8",
            )
            self.assertEqual(
                self._load()(path), {"q1": {"111": "R", "222": "N"}}
            )

    def test_duplicate_pair_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "qrels.csv"
            path.write_text(
                "query_id,pmid,adjudication_label\nq1,111,R\nq1,111,N\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "duplicate judgment"):
                self._load()(path)

    def test_duplicate_pair_with_identical_label_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "qrels.csv"
            path.write_text(
                "query_id,pmid,adjudication_label\nq1,111,R\nq1,111,R\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "duplicate judgment"):
                self._load()(path)


class TestDiagnoseQrelsDuplicateRejection(unittest.TestCase):
    def _load(self):
        from diagnose_e0_zero_results import load_qrels

        return load_qrels

    def test_valid_rows_load(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "qrels.csv"
            path.write_text(
                "query_id,pmid,initial_label\nq1,111,R\nq1,222,U\n",
                encoding="utf-8",
            )
            self.assertEqual(
                self._load()(path), {"q1": {"111": "R", "222": "U"}}
            )

    def test_duplicate_pair_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "qrels.csv"
            path.write_text(
                "query_id,pmid,initial_label\nq1,111,R\nq1,111,N\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "duplicate judgment"):
                self._load()(path)


class TestTrecQrelsDuplicateRejection(unittest.TestCase):
    def _load(self):
        from e0_common import load_qrels

        return load_qrels

    def test_valid_qrels_load(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "qrels.txt"
            path.write_text("1 0 12345 2\n2 0 12346 0\n", encoding="utf-8")
            self.assertEqual(
                self._load()(path), {"1": {"12345": 2}, "2": {"12346": 0}}
            )

    def test_duplicate_pair_rejected_with_line_number(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "qrels.txt"
            path.write_text("1 0 12345 2\n1 0 12345 1\n", encoding="utf-8")
            with self.assertRaisesRegex(
                ValueError, "duplicate qrels judgment at line 2"
            ):
                self._load()(path)


if __name__ == "__main__":
    unittest.main()

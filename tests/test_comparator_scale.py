"""Scale contracts: the comparator must sweep COMPLETE candidate ranges.

A fixed result window silently truncates the reference side of the
comparison once a query matches more documents than the window holds.
These tests exceed the two thresholds called out by the independent
review -- 1,000 and 100,000 candidates -- and verify that both engines
see the full range, that parity holds end-to-end over it, and that a
range mismatch would be declared instead of compared truncated.

Corpora are synthetic and local: every document contains one common
term, so the candidate set equals the corpus size exactly and the
comparison is deterministic.  No network access.
"""
from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import compare_segment_vs_reference as harness  # noqa: E402

import spark.segment_index as si  # noqa: E402
from spark.ingest import initialize_database  # noqa: E402

TERM = "biomarker"
MODE = "or"
QUERIES = [("q1", TERM)]
JUDGMENTS = {"q1": {"1": "R"}}


def bulk_rows(n: int) -> list[tuple[str, str, str, str]]:
    """Deterministic corpus of n documents all matching ``TERM``."""
    rows: list[tuple[str, str, str, str]] = []
    for i in range(n):
        pmid = str(5_000_000 + i)
        title = f"{TERM} study {i}"
        abstract = f"{TERM} cohort evidence {i}" if i % 3 else f"{TERM} review {i}"
        rows.append((pmid, title, abstract, "[]"))
    return rows


def make_bulk_db(path: Path, rows: list[tuple[str, str, str, str]]) -> None:
    con = sqlite3.connect(path)
    initialize_database(con)
    con.executemany(
        "INSERT INTO docs(pmid,title,abstract,doi,pmcid,mesh_json,content_sha256) "
        "VALUES(?,?,?,?,?,?,?)",
        [(pmid, title, abstract, "", "", mesh, "0" * 64)
         for pmid, title, abstract, mesh in rows],
    )
    con.executemany(
        "INSERT INTO docs_fts(rowid,pmid,title,abstract,mesh) VALUES(?,?,?,?,?)",
        [(int(pmid), pmid, title, abstract, mesh)
         for pmid, title, abstract, mesh in rows],
    )
    con.commit()
    con.close()


class ComparatorScaleCase(unittest.TestCase):
    """Shared build-and-compare fixture for the exhaustion contracts."""

    def _build(self, root: Path, n: int) -> tuple[str, str]:
        db = root / "scale.sqlite"
        idx = root / "scale_index"
        make_bulk_db(db, bulk_rows(n))
        si.build_segment_index(db, idx, segment_size=2048)
        return str(db), str(idx)

    def _run_both(self, db: str, idx: str) -> dict:
        ref = harness.run_reference(db, QUERIES, [MODE], 100)
        seg = harness.run_segment(idx, QUERIES, [MODE], 100)
        return harness._parity_report(ref, seg, QUERIES, JUDGMENTS, [MODE], 100)


class TestComparisonBeyond1000(ComparatorScaleCase):
    def test_full_range_swept_across_two_pages(self):
        # 1,250 candidates with the default page size of 1,000: the old
        # fixed window truncated here; the sweep paginates 1000 + 250.
        n = 1_250
        with tempfile.TemporaryDirectory() as tmp:
            db, idx = self._build(Path(tmp), n)
            ref = harness.run_reference(db, QUERIES, [MODE], 100)
            seg = harness.run_segment(idx, QUERIES, [MODE], 100)
            self.assertEqual(len(ref["full"][MODE]["q1"]), n)
            self.assertEqual(len(seg["full"][MODE]["q1"]), n)
            # The requested top-K window stays truncated as asked.
            self.assertEqual(len(ref["rankings"][MODE]["q1"]), 100)
            self.assertEqual(len(seg["rankings"][MODE]["q1"]), 100)
            report = harness._parity_report(
                ref, seg, QUERIES, JUDGMENTS, [MODE], 100)
            mode = report["modes"][MODE]
            self.assertEqual(mode["candidates"]["range_mismatch_queries"], 0)
            self.assertEqual(mode["candidates"]["exact_set_match"], 1.0)
            self.assertEqual(mode["candidates"]["reference_full_docs"], n)
            self.assertEqual(mode["candidates"]["segment_full_docs"], n)
            self.assertEqual(mode["ordering"]["full_order_match"], 1.0)
            self.assertEqual(mode["scores"]["exact_full_score_match"], 1.0)
            self.assertEqual(mode["scores"]["compared_doc_pairs"], n)


class TestComparisonBeyond100000(ComparatorScaleCase):
    def setUp(self):
        # Raise the page size so the 100k sweep runs in two pages instead of
        # one hundred; the exhausted range is identical either way.  The
        # setting is bounded and restored after the test.
        self._old_limit = os.environ.get("SPARK_MAX_SEARCH_LIMIT")
        os.environ["SPARK_MAX_SEARCH_LIMIT"] = "100000"

    def tearDown(self):
        if self._old_limit is None:
            os.environ.pop("SPARK_MAX_SEARCH_LIMIT", None)
        else:
            os.environ["SPARK_MAX_SEARCH_LIMIT"] = self._old_limit

    def test_full_range_swept_beyond_100000_candidates(self):
        # 100,500 candidates swept as 100,000 + 500; both engines must
        # agree over the complete range, not just the first window.
        n = 100_500
        with tempfile.TemporaryDirectory() as tmp:
            db, idx = self._build(Path(tmp), n)
            ref = harness.run_reference(db, QUERIES, [MODE], 100)
            seg = harness.run_segment(idx, QUERIES, [MODE], 100)
            self.assertEqual(len(ref["full"][MODE]["q1"]), n)
            self.assertEqual(len(seg["full"][MODE]["q1"]), n)
            report = harness._parity_report(
                ref, seg, QUERIES, JUDGMENTS, [MODE], 100)
            mode = report["modes"][MODE]
            self.assertEqual(mode["candidates"]["range_mismatch_queries"], 0)
            self.assertEqual(mode["candidates"]["exact_set_match"], 1.0)
            self.assertEqual(mode["candidates"]["mean_jaccard"], 1.0)
            self.assertEqual(mode["candidates"]["reference_full_docs"], n)
            self.assertEqual(mode["candidates"]["segment_full_docs"], n)
            self.assertEqual(mode["ordering"]["full_order_match"], 1.0)
            self.assertEqual(mode["scores"]["exact_full_score_match"], 1.0)
            self.assertEqual(mode["scores"]["max_abs_score_delta"], 0.0)
            self.assertEqual(mode["scores"]["compared_doc_pairs"], n)


if __name__ == "__main__":
    unittest.main()

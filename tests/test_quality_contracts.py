"""SPARK quality-contract tests for ingestion, provenance and ranking."""
from __future__ import annotations

import gzip
import math
import sqlite3
import tempfile
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

from spark.ingest import ingest_file
from spark.provenance import verify_evidence
from spark.retrieval import reciprocal_rank_fusion, search

ARTICLE = b"""<PubmedArticle>
  <MedlineCitation><PMID>9001</PMID><Article>
    <ArticleTitle>Evidence for cardiac care</ArticleTitle>
    <Abstract><AbstractText>Patients received beta-blocker therapy.</AbstractText></Abstract>
  </Article></MedlineCitation>
</PubmedArticle>"""
PUBMED = b'<?xml version="1.0"?><PubmedArticleSet>' + ARTICLE + b"</PubmedArticleSet>"


class TestSparkIngestionContracts(unittest.TestCase):
    def test_malformed_stream_rolls_back_previously_parsed_records(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "partial.xml", root / "spark.db"
            source.write_bytes(PUBMED.replace(b"</PubmedArticleSet>", b"<truncated>"))
            with self.assertRaises(ET.ParseError):
                ingest_file(source, database)
            with sqlite3.connect(database) as connection:
                self.assertEqual(connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0], 0)
                self.assertEqual(
                    connection.execute("SELECT COUNT(*) FROM docs_fts").fetchone()[0], 0
                )

    def test_gzip_stream_is_decoded_and_verified(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "baseline.xml.gz", root / "spark.db"
            with gzip.open(source, "wb") as stream:
                stream.write(PUBMED)
            result = ingest_file(source, database)
            self.assertEqual(
                result,
                {
                    "parsed": 1,
                    "imported": 1,
                    "skipped_empty": 0,
                    "skipped_deleted": 0,
                    "rejected_invalid": 0,
                    "deleted": 0,
                }
            )
            evidence = verify_evidence(database, "9001", "beta-blocker therapy")
            self.assertTrue(evidence["record_integrity_valid"])
            self.assertTrue(evidence["quote_found"])

    def test_duplicate_identifier_inside_one_feed_is_last_record_wins(self) -> None:
        updated = ARTICLE.replace(b"cardiac care", b"oncology care")
        feed = (
            b'<?xml version="1.0"?><PubmedArticleSet>'
            + ARTICLE
            + updated
            + b"</PubmedArticleSet>"
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "updates.xml", root / "spark.db"
            source.write_bytes(feed)
            result = ingest_file(source, database)
            self.assertEqual(result["parsed"], 2)
            self.assertEqual(result["imported"], 2)
            self.assertEqual(search(str(database), "oncology")[0]["pmid"], "9001")
            self.assertEqual(search(str(database), "cardiac"), [])

    def test_evidence_offsets_are_unicode_code_point_offsets(self) -> None:
        unicode_article = ARTICLE.replace(
            b"Patients received beta-blocker therapy.",
            "Patients received β-blocker therapy.".encode(),
        )
        feed = b'<?xml version="1.0"?><PubmedArticleSet>' + unicode_article + b"</PubmedArticleSet>"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "unicode.xml", root / "spark.db"
            source.write_bytes(feed)
            ingest_file(source, database)
            evidence = verify_evidence(database, "9001", "β-blocker")
            self.assertTrue(evidence["quote_found"])
            abstract = "Patients received β-blocker therapy."
            self.assertEqual(evidence["start_offset"], abstract.index("β-blocker"))
            self.assertEqual(evidence["end_offset"], abstract.index("β-blocker") + len("β-blocker"))


class TestSparkRankingContracts(unittest.TestCase):
    def test_duplicate_identifier_contributes_only_at_first_rank(self) -> None:
        result = reciprocal_rank_fusion([["A", "A", "B"]], k=10)
        scores = dict(result)
        self.assertAlmostEqual(scores["A"], 1 / 11)
        self.assertAlmostEqual(scores["B"], 1 / 13)

    def test_weighted_fusion_is_deterministic_and_zero_weight_is_neutral(self) -> None:
        rankings = [["B", "A"], ["A", "C"]]
        result = reciprocal_rank_fusion(rankings, k=20, weights=[2.0, 0.0])
        self.assertEqual(result, reciprocal_rank_fusion(rankings, k=20, weights=[2.0, 0.0]))
        self.assertEqual(result[0][0], "B")
        self.assertAlmostEqual(dict(result)["C"], 0.0)

    def test_invalid_fusion_parameters_fail_closed(self) -> None:
        for weight in (-1.0, math.inf, -math.inf, math.nan):
            with self.subTest(weight=weight), self.assertRaises(ValueError):
                reciprocal_rank_fusion([["A"]], weights=[weight])
        with self.assertRaises(ValueError):
            reciprocal_rank_fusion([["A"]], k=0)
        with self.assertRaises(ValueError):
            reciprocal_rank_fusion([["A"]], weights=[])
        with self.assertRaises(ValueError):
            reciprocal_rank_fusion([["A", " "]])
        with self.assertRaises(ValueError):
            reciprocal_rank_fusion([["A"]], k=True)


class TestSparkSearchContracts(unittest.TestCase):
    def test_limit_is_bounded_before_database_access(self) -> None:
        for limit in (0, -1, 1001):
            with self.subTest(limit=limit), self.assertRaises(ValueError):
                search(":memory:", "cardiac", limit=limit)

    def test_mesh_expansion_requires_a_staged_index(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "empty.db"
            with self.assertRaisesRegex(ValueError, "MeSH index not found"):
                search(str(database), "cardiac", mesh_expand=True)


if __name__ == "__main__":
    unittest.main()

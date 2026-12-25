"""Tests for SPARK's Python-native core."""
from __future__ import annotations

import gzip
import sqlite3
import tempfile
import unittest
from pathlib import Path

from spark.ingest import ingest_file
from spark.provenance import verify_evidence
from spark.retrieval import reciprocal_rank_fusion, search

XML = b"""<?xml version="1.0"?>
<PubmedArticleSet>
  <PubmedArticle>
    <MedlineCitation>
      <PMID>123</PMID>
      <Article>
        <ArticleTitle>Heart failure treatment</ArticleTitle>
        <Abstract>
          <AbstractText>Patients received medical treatment.</AbstractText>
        </Abstract>
      </Article>
    </MedlineCitation>
    <PubmedData>
      <ArticleIdList><ArticleId IdType="doi">10.1/test</ArticleId></ArticleIdList>
    </PubmedData>
  </PubmedArticle>
</PubmedArticleSet>"""


class TestPythonCore(unittest.TestCase):
    def test_gzip_ingestion_search_and_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "baseline.xml.gz", root / "index.db"
            with gzip.open(source, "wb") as stream:
                stream.write(XML)
            self.assertEqual(ingest_file(source, database)["imported"], 1)
            results = search(str(database), "heart failure")
            self.assertEqual(results[0]["pmid"], "123")
            evidence = verify_evidence(str(database), "123", "medical treatment")
            self.assertTrue(evidence["quote_found"])
            self.assertTrue(evidence["record_integrity_valid"])
            self.assertEqual(evidence["start_offset"], 18)

    def test_tampered_record_fails_integrity_verification(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "source.xml", root / "index.db"
            source.write_bytes(XML)
            ingest_file(source, database)
            with sqlite3.connect(database) as connection:
                connection.execute(
                    "UPDATE docs SET abstract=? WHERE pmid='123'",
                    ("tampered text with medical treatment",),
                )
            evidence = verify_evidence(database, "123", "medical treatment")
            self.assertTrue(evidence["quote_found"])
            self.assertFalse(evidence["record_integrity_valid"])

    def test_duplicate_pmid_updates_document_and_fts(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            first = root / "first.xml"
            second = root / "second.xml"
            first.write_bytes(XML)
            second.write_bytes(XML.replace(b"Heart failure", b"Updated oncology"))
            ingest_file(first, database)
            ingest_file(second, database)
            self.assertEqual(search(str(database), "oncology")[0]["pmid"], "123")
            self.assertEqual(search(str(database), "heart failure"), [])

    def test_empty_pubmed_set_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "empty.xml", root / "index.db"
            source.write_text("<PubmedArticleSet/>", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "No PubMedArticle"):
                ingest_file(source, database)

    def test_missing_input_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(FileNotFoundError):
                ingest_file(Path(directory) / "missing.xml", Path(directory) / "index.db")

    def test_rrf_is_deterministic(self) -> None:
        result = reciprocal_rank_fusion([["A", "B"], ["B", "C"]])
        self.assertEqual(result[0][0], "B")

    def test_empty_query_rejected(self) -> None:
        with self.assertRaises(ValueError):
            search(":memory:", " ")


if __name__ == "__main__":
    unittest.main()

"""Tests for the Python-native SPARK ingestion, retrieval and evidence core."""
from __future__ import annotations

import gzip
import tempfile
import unittest
from pathlib import Path

from spark_pubmed.ingest import ingest_file
from spark_pubmed.provenance import verify_evidence
from spark_pubmed.retrieval import reciprocal_rank_fusion, search

XML = b"""<?xml version="1.0"?>
<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>123</PMID><Article>
<ArticleTitle>Heart failure treatment</ArticleTitle><Abstract><AbstractText>Patients received medical treatment.</AbstractText></Abstract>
</Article></MedlineCitation><PubmedData><ArticleIdList><ArticleId IdType="doi">10.1/test</ArticleId></ArticleIdList></PubmedData></PubmedArticle></PubmedArticleSet>"""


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
            self.assertEqual(evidence["start_offset"], 16)

    def test_rrf_is_deterministic(self) -> None:
        result = reciprocal_rank_fusion([["A", "B"], ["B", "C"]])
        self.assertEqual(result[0][0], "B")

    def test_empty_query_rejected(self) -> None:
        with self.assertRaises(ValueError):
            search(":memory:", " ")


if __name__ == "__main__":
    unittest.main()

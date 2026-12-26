"""FTS5 query-safety contracts for user-facing lexical search."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from spark.ingest import ingest_file
from spark.retrieval import build_fts_query, search

ARTICLE = b"""<PubmedArticle>
  <MedlineCitation><PMID>77</PMID><Article>
    <ArticleTitle>Heart failure treatment</ArticleTitle>
    <Abstract><AbstractText>Patients received medical treatment.</AbstractText></Abstract>
  </Article></MedlineCitation>
</PubmedArticle>"""
PUBMED = b'<?xml version="1.0"?><PubmedArticleSet>' + ARTICLE + b"</PubmedArticleSet>"


class TestFtsQueryBuilder(unittest.TestCase):
    def test_plain_tokens_are_quoted_and_joined_with_and(self) -> None:
        self.assertEqual(build_fts_query("heart failure"), '"heart" "failure"')

    def test_internal_quotes_are_escaped(self) -> None:
        self.assertEqual(build_fts_query('a"b'), '"a""b"')

    def test_operator_syntax_is_neutralized_into_plain_terms(self) -> None:
        self.assertEqual(
            build_fts_query('night (OR "unbalanced AND NEAR('),
            '"night" "(OR" """unbalanced" "AND" "NEAR("',
        )

    def test_empty_query_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            build_fts_query("   ")


class TestSearchSafety(unittest.TestCase):
    def _database(self, root: Path) -> str:
        source = root / "baseline.xml"
        source.write_bytes(PUBMED)
        database = root / "index.db"
        ingest_file(source, database)
        return str(database)

    def test_hostile_query_never_crashes_match(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            hostile = 'heart (failure OR "unbalanced AND NEAR('
            results = search(database, hostile)
            self.assertIsInstance(results, list)

    def test_plain_text_still_matches_indexed_terms(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            self.assertEqual(search(database, "heart failure")[0]["pmid"], "77")

    def test_operator_only_query_matches_nothing_without_error(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            self.assertEqual(search(database, "AND OR NOT NEAR"), [])

    def test_limit_beyond_configured_maximum_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            with patch("spark.retrieval.load_settings") as factory:
                factory.return_value.max_search_limit = 5
                with self.assertRaisesRegex(ValueError, "between 1 and 5"):
                    search(database, "heart", limit=6)


if __name__ == "__main__":
    unittest.main()

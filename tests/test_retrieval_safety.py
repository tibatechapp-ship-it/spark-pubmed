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

    def test_oversized_queries_fail_closed(self) -> None:
        with self.assertRaisesRegex(ValueError, "exceed"):
            build_fts_query(" ".join(["heart"] * 65))
        with self.assertRaisesRegex(ValueError, "exceed"):
            build_fts_query("a" * 4097)
        # Boundary values still pass.
        build_fts_query(" ".join(["heart"] * 64))
        build_fts_query("a" * 4096)

    def test_equal_bm25_scores_have_deterministic_order(self) -> None:
        twin = (
            b'<?xml version="1.0"?><PubmedArticleSet>'
            b"<PubmedArticle><MedlineCitation><PMID>2</PMID><Article>"
            b"<ArticleTitle>Identical wording</ArticleTitle>"
            b"<Abstract><AbstractText>Shared treatment language.</AbstractText></Abstract>"
            b"</Article></MedlineCitation></PubmedArticle>"
            b"<PubmedArticle><MedlineCitation><PMID>1</PMID><Article>"
            b"<ArticleTitle>Identical wording</ArticleTitle>"
            b"<Abstract><AbstractText>Shared treatment language.</AbstractText></Abstract>"
            b"</Article></MedlineCitation></PubmedArticle>"
            b"</PubmedArticleSet>"
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "twins.xml", root / "twins.db"
            source.write_bytes(twin)
            ingest_file(source, database)
            results = search(str(database), "treatment")
            self.assertEqual([row["pmid"] for row in results], ["1", "2"])
            self.assertEqual(
                [row["pmid"] for row in results],
                [row["pmid"] for row in search(str(database), "treatment")],
            )

    def test_negative_offset_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            with self.assertRaisesRegex(ValueError, "offset must be non-negative"):
                search(database, "heart", offset=-1)

    def test_offset_paginates_the_same_deterministic_order(self) -> None:
        twin = (
            b'<?xml version="1.0"?><PubmedArticleSet>'
            b"<PubmedArticle><MedlineCitation><PMID>2</PMID><Article>"
            b"<ArticleTitle>Identical wording</ArticleTitle>"
            b"<Abstract><AbstractText>Shared treatment language.</AbstractText></Abstract>"
            b"</Article></MedlineCitation></PubmedArticle>"
            b"<PubmedArticle><MedlineCitation><PMID>1</PMID><Article>"
            b"<ArticleTitle>Identical wording</ArticleTitle>"
            b"<Abstract><AbstractText>Shared treatment language.</AbstractText></Abstract>"
            b"</Article></MedlineCitation></PubmedArticle>"
            b"</PubmedArticleSet>"
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "twins.xml", root / "twins.db"
            source.write_bytes(twin)
            ingest_file(source, database)
            full = search(str(database), "treatment", limit=2)
            page1 = search(str(database), "treatment", limit=1)
            page2 = search(str(database), "treatment", limit=1, offset=1)
            self.assertEqual([row["pmid"] for row in full], ["1", "2"])
            self.assertEqual(page1 + page2, full)
            self.assertEqual(
                search(str(database), "treatment", limit=1, offset=2), []
            )

    def test_uninitialized_database_fails_with_actionable_error(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "missing.db"
            with self.assertRaisesRegex(ValueError, "run 'spark ingest' first"):
                search(str(database), "heart")


if __name__ == "__main__":
    unittest.main()

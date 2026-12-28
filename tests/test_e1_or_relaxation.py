"""Experiment E1 contracts: OR-relaxed FTS5 matching stays safe and additive.

ADR-0004 adopts the E1 OR-relaxed policy as the default match mode. The frozen
baseline behaviour (strict AND via ``build_fts_query``) must remain available
byte-identically through explicit ``match_mode="and"``; every mode keeps the
same fail-closed quoting and size guards.
"""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from spark.ingest import ingest_file
from spark.retrieval import build_fts_query, build_fts_query_relaxed, search

ARTICLE_A = b"""<PubmedArticle>
  <MedlineCitation><PMID>101</PMID><Article>
    <ArticleTitle>Corticosteroids in severe pneumonia</ArticleTitle>
    <Abstract><AbstractText>Mortality fell in hospitalised adults.</AbstractText></Abstract>
  </Article></MedlineCitation>
</PubmedArticle>"""
ARTICLE_B = b"""<PubmedArticle>
  <MedlineCitation><PMID>202</PMID><Article>
    <ArticleTitle>Mortality trends in cardiology</ArticleTitle>
    <Abstract><AbstractText>Registry data for hospitalised adults.</AbstractText></Abstract>
  </Article></MedlineCitation>
</PubmedArticle>"""
PUBMED = (
    b'<?xml version="1.0"?><PubmedArticleSet>'
    + ARTICLE_A
    + ARTICLE_B
    + b"</PubmedArticleSet>"
)


class TestRelaxedQueryBuilder(unittest.TestCase):
    def test_tokens_are_quoted_and_joined_with_or(self) -> None:
        self.assertEqual(
            build_fts_query_relaxed("heart failure"), '"heart" OR "failure"'
        )

    def test_internal_quotes_are_escaped(self) -> None:
        self.assertEqual(build_fts_query_relaxed('a"b'), '"a""b"')

    def test_operator_syntax_is_neutralized_into_plain_terms(self) -> None:
        self.assertEqual(
            build_fts_query_relaxed('night (OR "unbalanced AND NEAR('),
            '"night" OR "(OR" OR """unbalanced" OR "AND" OR "NEAR("',
        )

    def test_empty_query_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            build_fts_query_relaxed("   ")

    def test_size_guards_match_strict_builder(self) -> None:
        with self.assertRaises(ValueError):
            build_fts_query_relaxed("term " * 65)
        with self.assertRaises(ValueError):
            build_fts_query_relaxed("x" * 4097)

    def test_strict_builder_is_unchanged(self) -> None:
        self.assertEqual(build_fts_query("heart failure"), '"heart" "failure"')


class TestRelaxedSearchBehaviour(unittest.TestCase):
    def _database(self, root: Path) -> str:
        source = root / "baseline.xml"
        source.write_bytes(PUBMED)
        database = root / "index.db"
        ingest_file(source, database)
        return str(database)

    def test_or_mode_retrieves_partial_matches_and_returns_nothing(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            and_results = search(
                database, "corticosteroids registry", limit=100, match_mode="and"
            )
            or_results = search(
                database, "corticosteroids registry", limit=100, match_mode="or"
            )
            self.assertEqual(and_results, [])  # no doc contains both terms
            pmids = {row["pmid"] for row in or_results}
            self.assertEqual(pmids, {"101", "202"})

    def test_or_mode_ranks_multi_term_documents_first(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            results = search(
                database, "corticosteroids mortality hospitalised", limit=100, match_mode="or"
            )
            self.assertEqual(results[0]["pmid"], "101")

    def test_default_match_mode_is_adopted_or_policy(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            # discriminating query: strict AND returns nothing, OR returns both
            query = "corticosteroids registry"
            self.assertEqual(
                search(database, query, limit=100),
                search(database, query, limit=100, match_mode="or"),
            )
            self.assertEqual(
                {row["pmid"] for row in search(database, query, limit=100)},
                {"101", "202"},
            )
            # the strict baseline expression itself stays byte-identical
            self.assertEqual(
                build_fts_query("mortality hospitalised"),
                '"mortality" "hospitalised"',
            )

    def test_mesh_expand_resolves_default_to_strict_and(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            # default + mesh_expand must resolve to 'and' and fail on the
            # missing MeSH index, not on a mode-conflict error
            with self.assertRaisesRegex(ValueError, "MeSH index not found"):
                search(database, "mortality", limit=10, mesh_expand=True)
            with self.assertRaisesRegex(ValueError, "mesh_expand"):
                search(database, "mortality", limit=10, mesh_expand=True, match_mode="or")

    def test_unknown_match_mode_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            with self.assertRaisesRegex(ValueError, "match_mode"):
                search(database, "mortality", limit=100, match_mode="fuzzy")

    def test_or_mode_rejects_empty_query_and_bad_limit(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            with self.assertRaises(ValueError):
                search(database, "   ", limit=100, match_mode="or")
            with self.assertRaises(ValueError):
                search(database, "mortality", limit=0, match_mode="or")

    def test_or_mode_is_deterministic_on_ties(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            # both docs match "hospitalised" with similar BM25 mass; ordering
            # must be stable by (score, pmid) across repeated calls
            first = [row["pmid"] for row in search(database, "hospitalised", limit=100)]
            second = [row["pmid"] for row in search(database, "hospitalised", limit=100)]
            self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()

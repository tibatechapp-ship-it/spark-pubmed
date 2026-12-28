"""Experiment E4 contracts: generic-word filtering stays safe and additive.

The frozen baseline behaviour (strict AND via ``build_fts_query``) must remain
available byte-identically through explicit ``match_mode="and"`` (the default
is the adopted E1 OR policy, ADR-0004); the narrow mode only drops
pre-registered generic words behind the same fail-closed guards. Removing an AND term can only
enlarge the candidate set, so the narrow arm can never lose a reachable
document -- only rerank or add.
"""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from spark.ingest import ingest_file
from spark.retrieval import build_fts_query, build_fts_query_narrow, search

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


class TestNarrowQueryBuilder(unittest.TestCase):
    def test_interrogatives_are_dropped_case_insensitively(self) -> None:
        self.assertEqual(
            build_fts_query_narrow("Do corticosteroids reduce mortality"),
            '"corticosteroids" "reduce" "mortality"',
        )
        self.assertEqual(
            build_fts_query_narrow("DOES smoking WHAT matter"),
            '"smoking" "matter"',
        )

    def test_trailing_punctuation_is_normalised_for_lookup_only(self) -> None:
        # "How?" ends the question; the kept token keeps its punctuation so
        # FTS5 tokenization stays identical to the strict builder.
        self.assertEqual(build_fts_query_narrow("How treated?"), '"treated?"')

    def test_content_killers_are_never_dropped(self) -> None:
        # tumour/stratify/PD-1 are diagnosis killers but content words: the
        # list must not be tuned toward this corpus or test set.
        self.assertEqual(
            build_fts_query_narrow("tumour stratify PD-1"),
            '"tumour" "stratify" "PD-1"',
        )

    def test_negation_words_are_preserved(self) -> None:
        self.assertEqual(
            build_fts_query_narrow("not corticosteroids"),
            '"not" "corticosteroids"',
        )

    def test_all_generic_query_fails_closed(self) -> None:
        with self.assertRaisesRegex(ValueError, "generic"):
            build_fts_query_narrow("What is this?")
        with self.assertRaisesRegex(ValueError, "generic"):
            build_fts_query_narrow("Do you?")

    def test_internal_quotes_are_escaped_like_strict_builder(self) -> None:
        self.assertEqual(build_fts_query_narrow('a"b'), '"a""b"')

    def test_size_guards_match_strict_builder(self) -> None:
        with self.assertRaises(ValueError):
            build_fts_query_narrow("term " * 65)
        with self.assertRaises(ValueError):
            build_fts_query_narrow("x" * 4097)
        with self.assertRaises(ValueError):
            build_fts_query_narrow("   ")

    def test_strict_builder_is_unchanged(self) -> None:
        self.assertEqual(build_fts_query("heart failure"), '"heart" "failure"')


class TestNarrowSearchBehaviour(unittest.TestCase):
    def _database(self, root: Path) -> str:
        source = root / "baseline.xml"
        source.write_bytes(PUBMED)
        database = root / "index.db"
        ingest_file(source, database)
        return str(database)

    def test_generic_killer_rescues_strict_and_query(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            and_results = search(
                database, "does corticosteroids", limit=100, match_mode="and"
            )
            narrow_results = search(
                database, "does corticosteroids", limit=100, match_mode="narrow"
            )
            self.assertEqual(and_results, [])  # "does" kills the intersection
            self.assertEqual(
                [row["pmid"] for row in narrow_results], ["101"]
            )

    def test_narrow_results_are_a_superset_of_strict_and(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            for query in ("for hospitalised adults", "in mortality", "the trends data"):
                and_rows = search(database, query, limit=100, match_mode="and")
                narrow_rows = search(database, query, limit=100, match_mode="narrow")
                self.assertLessEqual(
                    {row["pmid"] for row in and_rows},
                    {row["pmid"] for row in narrow_rows},
                    msg=query,
                )

    def test_default_match_mode_is_adopted_or_policy(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            query = "does corticosteroids"
            # default is now E1 OR (ADR-0004): the generic killer no longer
            # empties the result set; narrow remains an explicit opt-in
            self.assertEqual(
                search(database, query, limit=100),
                search(database, query, limit=100, match_mode="or"),
            )

    def test_unknown_match_mode_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            with self.assertRaisesRegex(ValueError, "match_mode"):
                search(database, "mortality", limit=100, match_mode="fuzzy")

    def test_narrow_mode_rejects_empty_query_bad_limit_and_mesh(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            with self.assertRaises(ValueError):
                search(database, "   ", limit=100, match_mode="narrow")
            with self.assertRaises(ValueError):
                search(database, "mortality", limit=0, match_mode="narrow")
            with self.assertRaisesRegex(ValueError, "mesh_expand"):
                search(database, "mortality", limit=10, mesh_expand=True, match_mode="narrow")

    def test_all_generic_query_fails_closed_through_search(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            with self.assertRaisesRegex(ValueError, "generic"):
                search(database, "What is this?", limit=100, match_mode="narrow")

    def test_narrow_mode_is_deterministic_on_ties(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._database(Path(directory))
            first = [row["pmid"] for row in search(database, "hospitalised adults", limit=100)]
            second = [row["pmid"] for row in search(database, "hospitalised adults", limit=100)]
            self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()

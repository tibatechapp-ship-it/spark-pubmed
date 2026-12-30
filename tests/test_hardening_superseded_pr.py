"""Focused hardening tests folded from the superseded comprehensive-review PR.

Covers the two behaviors that were unique to that branch after the five
comparator defects landed through the dedicated fix branch:

1. ``evaluate_policy`` reports its aggregate keys with the actual cutoff used
   (``ndcg@5``/``p@5`` at ``cutoff=5``), instead of hardcoded ``@10`` names.
2. Meta-filter LIKE clauses escape SQL wildcards (``%``/``_``/``\\``) so a
   journal or publication-type filter matches literal characters only, and
   boolean ``year``/``limit`` values fail closed.
"""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark.ingest import ingest_file
from spark.judgment_policies import evaluate_policy
from spark.retrieval import search


def _build_pubmed_xml(path: Path, count: int, *, common_term: str = "cardiology") -> Path:
    parts = ['<?xml version="1.0" encoding="utf-8"?><PubmedArticleSet>']
    for idx in range(1, count + 1):
        extra = "biomarker" if idx % 3 == 0 else "therapy"
        parts.append(
            f"<PubmedArticle><MedlineCitation><PMID>{idx}</PMID>"
            f"<Article><Journal><Title>Journal of Medicine</Title>"
            f"<JournalIssue><PubDate><Year>2025</Year></PubDate></JournalIssue></Journal>"
            f"<ArticleTitle>{common_term} study {idx} {extra}</ArticleTitle>"
            f"<Abstract><AbstractText>Clinical evidence for {common_term} "
            f"cohort {idx} with {extra}.</AbstractText></Abstract>"
            f"<Language>eng</Language>"
            f"<PublicationTypeList><PublicationType>Review</PublicationType></PublicationTypeList>"
            f"</Article></MedlineCitation></PubmedArticle>"
        )
    parts.append("</PubmedArticleSet>")
    path.write_text("".join(parts), encoding="utf-8")
    return path


class TestHardeningFromSupersededPR(unittest.TestCase):
    def test_judgment_policy_uses_dynamic_cutoff_keys(self) -> None:
        qrels = {"q1": {"1": "R", "2": "N"}}
        rankings = {"q1": ["1", "2"]}
        res5 = evaluate_policy(rankings, qrels, "strict", cutoff=5)
        self.assertIn("ndcg@5", res5)
        self.assertIn("p@5", res5)
        self.assertNotIn("ndcg@10", res5)
        self.assertNotIn("p@10", res5)

    def test_retrieval_escapes_like_wildcards_and_rejects_bool_filters(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            xml = _build_pubmed_xml(Path(tmp) / "meta.xml", 1, common_term="sepsis")
            db = Path(tmp) / "meta.sqlite"
            ingest_file(xml, db)

            self.assertEqual(search(db, "sepsis", journal="%"), [])
            self.assertEqual(search(db, "sepsis", journal="Of_Medicine"), [])
            self.assertEqual(len(search(db, "sepsis", journal="of medicine")), 1)
            with self.assertRaisesRegex(ValueError, "booleans"):
                search(db, "sepsis", year_from=True)  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                search(db, "sepsis", limit=True)  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()

"""Editorial notice backfill and relationship-persistence guarantees.

Databases indexed before notice tracking have no notice rows, so every
record resolves to ``unknown`` — which must never be read as healthy.
``spark notices-backfill`` repopulates the notice tables from the same
source files without touching document content, and an update to one end
of a relationship must never silently drop the other end's status.
"""
from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from spark.ingest import ingest_file
from spark.notices import backfill_notices, editorial_status
from spark.provenance import verify_evidence
from spark.retrieval import fetch_document, search


def article(pmid: str, relationships: str = "", publication_types: str = "") -> str:
    return (
        f"<PubmedArticle><MedlineCitation><PMID>{pmid}</PMID><Article>"
        "<ArticleTitle>Backfill test article</ArticleTitle>"
        "<Abstract><AbstractText>Evidence text for backfill.</AbstractText></Abstract>"
        f"<PublicationTypeList>{publication_types}</PublicationTypeList>"
        f"</Article>{relationships}</MedlineCitation></PubmedArticle>"
    )


def relationship(kind: str, pmid: str) -> str:
    return (
        f'<CommentsCorrectionsList><CommentsCorrections RefType="{kind}">'
        f"<RefSource>J Test. 2025;1:1.</RefSource>"
        f'<PMID Version="1">{pmid}</PMID>'
        "</CommentsCorrections></CommentsCorrectionsList>"
    )


class BackfillTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / "spark.db"
        self.baseline = self.root / "baseline.xml"
        self.baseline.write_text(
            '<?xml version="1.0"?><PubmedArticleSet>'
            + article("1", relationship("RetractionIn", "9"))
            + article("2")
            + article("9", relationship("RetractionOf", "1"))
            + "</PubmedArticleSet>",
            encoding="utf-8",
        )
        ingest_file(self.baseline, self.db)

    def _simulate_pre_feature_database(self) -> None:
        connection = sqlite3.connect(self.db)
        try:
            connection.execute("DELETE FROM docs_notices")
            connection.execute("DELETE FROM notice_targets")
            connection.commit()
        finally:
            connection.close()

    def _statuses(self) -> dict[str, str]:
        connection = sqlite3.connect(self.db)
        try:
            return {
                pmid: editorial_status(connection, pmid)["status"]
                for pmid in ("1", "2", "9")
            }
        finally:
            connection.close()

    def test_pre_feature_database_resolves_to_unknown_not_healthy(self) -> None:
        self._simulate_pre_feature_database()
        statuses = self._statuses()
        self.assertEqual(statuses, {"1": "unknown", "2": "unknown", "9": "unknown"})
        evidence = verify_evidence(self.db, "1", "Evidence text")
        self.assertEqual(evidence["editorial"]["status"], "unknown")

    def test_backfill_restores_statuses_from_source_files(self) -> None:
        self._simulate_pre_feature_database()
        connection = sqlite3.connect(self.db)
        try:
            stats = backfill_notices(connection, [self.baseline])
            connection.commit()
        finally:
            connection.close()
        self.assertEqual(stats["records_updated"], 3)
        self.assertEqual(stats["records_skipped"], 0)
        self.assertEqual(
            self._statuses(),
            {"1": "retracted", "2": "no_notice", "9": "retraction_notice"},
        )
        # Document content and evidence verification are untouched.
        evidence = verify_evidence(self.db, "1", "Evidence text")
        self.assertTrue(evidence["quote_found"])
        self.assertEqual(evidence["editorial"]["status"], "retracted")

    def test_backfill_skips_records_absent_from_the_index(self) -> None:
        extra = self.root / "extra.xml"
        extra.write_text(
            '<?xml version="1.0"?><PubmedArticleSet>'
            + article("501", relationship("RetractionIn", "502"))
            + article("502")
            + "</PubmedArticleSet>",
            encoding="utf-8",
        )
        connection = sqlite3.connect(self.db)
        try:
            stats = backfill_notices(connection, [extra])
            connection.commit()
        finally:
            connection.close()
        self.assertEqual(stats["records_skipped"], 2)
        self.assertEqual(stats["records_updated"], 0)
        connection = sqlite3.connect(self.db)
        try:
            imported = connection.execute(
                "SELECT COUNT(*) FROM docs_notices WHERE pmid IN ('501','502')"
            ).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(
            imported, 0, "backfill must not import documents, only describe the index"
        )

    def test_backfill_failure_rolls_back_to_unknown_state(self) -> None:
        self._simulate_pre_feature_database()
        broken = self.root / "broken.xml"
        broken.write_text("not xml at all", encoding="utf-8")
        connection = sqlite3.connect(self.db)
        try:
            import xml.etree.ElementTree as ET

            with self.assertRaises(ET.ParseError):
                backfill_notices(connection, [self.baseline, broken])
                connection.commit()
            connection.rollback()
        finally:
            connection.close()
        self.assertEqual(set(self._statuses().values()), {"unknown"})

    def test_updating_target_content_preserves_source_side_status(self) -> None:
        """Updating the retracted article (target) must not drop the notice
        source's reverse link or the target's retracted status."""
        revised = self.root / "update.xml"
        revised.write_text(
            '<?xml version="1.0"?><PubmedArticleSet>'
            + article(
                "1",
                publication_types="<PublicationType>Retracted Publication"
                "</PublicationType>",
            ).replace(
                "Backfill test article", "Revised title after correction"
            )
            + "</PubmedArticleSet>",
            encoding="utf-8",
        )
        ingest_file(revised, self.db)
        statuses = self._statuses()
        self.assertEqual(statuses["1"], "retracted")
        self.assertEqual(statuses["9"], "retraction_notice")

    def test_revised_notice_record_replaces_its_outgoing_links(self) -> None:
        """A notice record revised to point elsewhere must drop its stale
        outgoing link (see notices.forget on upsert) but keep the new one."""
        revised_notice = self.root / "notice_update.xml"
        revised_notice.write_text(
            '<?xml version="1.0"?><PubmedArticleSet>'
            + article("9", relationship("ErratumFor", "1"))
            + "</PubmedArticleSet>",
            encoding="utf-8",
        )
        ingest_file(revised_notice, self.db)
        statuses = self._statuses()
        # "9" is now an erratum notice, not a retraction notice.
        self.assertEqual(statuses["9"], "correction_notice")
        # "1" still carries its own direct RetractionIn relationship from the
        # baseline record (which was not revised); direct status has priority
        # over the incoming corrected link, so it stays retracted.
        self.assertEqual(statuses["1"], "retracted")

    def test_status_reaches_search_results_after_backfill(self) -> None:
        self._simulate_pre_feature_database()
        connection = sqlite3.connect(self.db)
        try:
            backfill_notices(connection, [self.baseline])
            connection.commit()
        finally:
            connection.close()
        hits = search(self.db, "Backfill test article")
        by_pmid = {str(hit["pmid"]): hit["editorial_status"] for hit in hits}
        self.assertEqual(by_pmid["1"], "retracted")
        self.assertEqual(by_pmid["2"], "no_notice")

    def test_fetch_document_reflects_backfilled_status(self) -> None:
        self._simulate_pre_feature_database()
        connection = sqlite3.connect(self.db)
        try:
            backfill_notices(connection, [self.baseline])
            connection.commit()
        finally:
            connection.close()
        self.assertEqual(
            fetch_document(self.db, "1")["editorial"]["status"], "retracted"
        )


if __name__ == "__main__":
    unittest.main()

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from spark.ingest import ingest_file
from spark.notices import editorial_status, editorial_statuses
from spark.provenance import verify_evidence
from spark.retrieval import fetch_document, search
from spark.snapshot_manager import SnapshotStore
from spark.update_coordinator import run_ingestion


def article(pmid: str, extra: str = "", publication_type: str = "") -> str:
    return (
        f"<PubmedArticle><MedlineCitation><PMID>{pmid}</PMID><Article>"
        "<ArticleTitle>Aspirin trial</ArticleTitle>"
        "<Abstract><AbstractText>Aspirin reduced risk.</AbstractText></Abstract>"
        f"{publication_type}</Article>{extra}</MedlineCitation></PubmedArticle>"
    )


def link(kind: str, pmid: str) -> str:
    return (
        f'<CommentsCorrectionsList><CommentsCorrections RefType="{kind}">'
        f"<RefSource>J Test</RefSource><PMID>{pmid}</PMID>"
        "</CommentsCorrections></CommentsCorrectionsList>"
    )


class NoticeTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / "spark.db"

    def _xml(self, *records: str, name: str = "a.xml") -> Path:
        path = self.root / name
        path.write_text(f"<PubmedArticleSet>{''.join(records)}</PubmedArticleSet>")
        return path

    def test_direct_statuses_reach_search_document_and_evidence(self) -> None:
        ingest_file(self._xml(
            article("1", link("RetractionIn", "9")),
            article("2", link("ExpressionOfConcernIn", "8")),
            article("3", link("ErratumIn", "7")),
            article("4"),
            article("5", publication_type=(
                "<PublicationTypeList><PublicationType>Retracted Publication</PublicationType>"
                "</PublicationTypeList>"
            )),
        ), self.db)
        got = {hit["pmid"]: hit["editorial_status"] for hit in search(self.db, "aspirin")}
        self.assertEqual(got, {
            "1": "retracted", "2": "concern", "3": "corrected",
            "4": "no_notice", "5": "retracted",
        })
        self.assertEqual(fetch_document(self.db, "1")["editorial"]["status"], "retracted")
        evidence = verify_evidence(self.db, "1", "reduced risk")
        self.assertTrue(evidence["quote_found"])
        self.assertEqual(evidence["editorial"]["status"], "retracted")

    def test_reverse_links_work_for_all_editorial_notice_families(self) -> None:
        ingest_file(self._xml(
            article("10", link("RetractionOf", "1")),
            article("20", link("ExpressionOfConcernFor", "2")),
            article("30", link("ErratumFor", "3")),
            article("1"), article("2"), article("3"),
        ), self.db)
        self.assertEqual(fetch_document(self.db, "1")["editorial"]["status"], "retracted")
        self.assertEqual(fetch_document(self.db, "2")["editorial"]["status"], "concern")
        self.assertEqual(fetch_document(self.db, "3")["editorial"]["status"], "corrected")
        self.assertEqual(fetch_document(self.db, "10")["editorial"]["status"], "retraction_notice")
        self.assertEqual(fetch_document(self.db, "20")["editorial"]["status"], "concern_notice")
        self.assertEqual(fetch_document(self.db, "30")["editorial"]["status"], "correction_notice")

    def test_notice_arriving_before_original_is_retained(self) -> None:
        ingest_file(self._xml(article("9", link("RetractionOf", "1"))), self.db)
        ingest_file(self._xml(article("1"), name="b.xml"), self.db)
        self.assertEqual(fetch_document(self.db, "1")["editorial"]["status"], "retracted")

    def test_deleting_notice_source_removes_obsolete_reverse_link(self) -> None:
        ingest_file(self._xml(
            article("1"), article("9", link("RetractionOf", "1")),
        ), self.db)
        deletion = self._xml(
            "<DeleteCitation><PMID>9</PMID></DeleteCitation>", name="b.xml"
        )
        ingest_file(deletion, self.db)
        self.assertEqual(fetch_document(self.db, "1")["editorial"]["status"], "no_notice")

    def test_retraction_has_precedence_over_concern_and_correction(self) -> None:
        ingest_file(self._xml(
            article("1", link("ErratumIn", "8") + link("ExpressionOfConcernIn", "9")
                    + link("RetractionIn", "10")),
        ), self.db)
        self.assertEqual(fetch_document(self.db, "1")["editorial"]["status"], "retracted")

    def test_unknown_is_distinct_from_verified_no_notice(self) -> None:
        ingest_file(self._xml(article("1")), self.db)
        self.assertEqual(fetch_document(self.db, "1")["editorial"]["status"], "no_notice")
        connection = sqlite3.connect(self.db)
        try:
            connection.execute("DELETE FROM docs_notices")
            connection.commit()
            self.assertEqual(editorial_status(connection, "1")["status"], "unknown")
        finally:
            connection.close()

    def test_old_database_without_notice_tables_fails_closed(self) -> None:
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        self.assertEqual(editorial_status(connection, "123")["status"], "unknown")

    def test_batched_lookup_handles_large_result_sets_and_deduplicates_ids(self) -> None:
        ingest_file(self._xml(*(article(str(i)) for i in range(1, 425))), self.db)
        connection = sqlite3.connect(self.db)
        try:
            results = editorial_statuses(connection, [str(i) for i in range(1, 425)] + ["1"])
            self.assertEqual(len(results), 424)
            self.assertTrue(all(value["status"] == "no_notice" for value in results.values()))
        finally:
            connection.close()

    def test_coordinated_update_records_notices_and_cleans_deleted_sources(self) -> None:
        source = self._xml(
            article("1"), article("9", link("RetractionOf", "1")),
            name="pubmed26n0001.xml",
        )
        store = SnapshotStore(self.root / "store")
        run_ingestion(store, [source], verify_md5=False)
        db = store.active_path()
        self.assertEqual(fetch_document(db, "1")["editorial"]["status"], "retracted")

        deletion = self._xml(
            "<DeleteCitation><PMID>9</PMID></DeleteCitation>",
            name="pubmed26in0001.xml",
        )
        run_ingestion(store, [deletion], verify_md5=False)
        status = fetch_document(store.active_path(), "1")["editorial"]["status"]
        self.assertEqual(status, "no_notice")


if __name__ == "__main__":
    unittest.main()

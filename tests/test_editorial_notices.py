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


def article(
    pmid: str,
    relationships: str = "",
    publication_types: str = "",
) -> str:
    return (
        f"<PubmedArticle><MedlineCitation><PMID>{pmid}</PMID><Article>"
        "<ArticleTitle>Editorial notice test article</ArticleTitle>"
        "<Abstract><AbstractText>Evidence text for provenance.</AbstractText></Abstract>"
        f"<PublicationTypeList>{publication_types}</PublicationTypeList>"
        f"</Article>{relationships}</MedlineCitation></PubmedArticle>"
    )


def relationship(kind: str, pmid: str | None = None) -> str:
    identifier = f"<PMID Version=\"1\">{pmid}</PMID>" if pmid else ""
    return (
        f'<CommentsCorrectionsList><CommentsCorrections RefType="{kind}">'
        f"<RefSource>J Test. 2025;1:1.</RefSource>{identifier}"
        "<Note>Related publication record.</Note>"
        "</CommentsCorrections></CommentsCorrectionsList>"
    )


class EditorialNoticeTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.database = self.root / "spark.db"

    def _xml(self, *records: str, name: str = "pubmed26n0001.xml") -> Path:
        path = self.root / name
        path.write_text(
            '<?xml version="1.0"?><PubmedArticleSet>'
            + "".join(records)
            + "</PubmedArticleSet>",
            encoding="utf-8",
        )
        return path

    def test_retractionin_and_retracted_publication_are_detected(self) -> None:
        self._xml(
            article("34736719", relationship("RetractionIn", "34996584")),
            article(
                "28029904",
                relationship("RetractionIn", "27775456")
                + relationship("RetractionOf", "27775456"),
                "<PublicationType>Retracted Publication</PublicationType>"
                "<PublicationType>Retraction Notice</PublicationType>",
            ),
        )
        ingest_file(self.root / "pubmed26n0001.xml", self.database)
        self.assertEqual(
            fetch_document(self.database, "34736719")["editorial"]["status"],
            "retracted",
        )
        self.assertEqual(
            fetch_document(self.database, "28029904")["editorial"]["status"],
            "retracted",
        )

    def test_notice_publication_types_work_without_a_pmid_relationship(self) -> None:
        self._xml(
            article(
                "101",
                publication_types="<PublicationType>Retraction Notice</PublicationType>",
            ),
            article(
                "102",
                publication_types="<PublicationType>Expression of Concern</PublicationType>",
            ),
            article(
                "103",
                publication_types="<PublicationType>Published Erratum</PublicationType>",
            ),
        )
        ingest_file(self.root / "pubmed26n0001.xml", self.database)
        self.assertEqual(
            fetch_document(self.database, "101")["editorial"]["status"],
            "retraction_notice",
        )
        self.assertEqual(
            fetch_document(self.database, "102")["editorial"]["status"],
            "concern_notice",
        )
        self.assertEqual(
            fetch_document(self.database, "103")["editorial"]["status"],
            "correction_notice",
        )

    def test_reverse_links_and_notice_record_statuses(self) -> None:
        self._xml(
            article(
                "901",
                relationship("RetractionOf", "1"),
                "<PublicationType>Retraction Notice</PublicationType>",
            ),
            article(
                "902",
                relationship("ExpressionOfConcernFor", "2"),
                "<PublicationType>Expression of Concern</PublicationType>",
            ),
            article(
                "903",
                relationship("ErratumFor", "3"),
                "<PublicationType>Published Erratum</PublicationType>",
            ),
            article("1"), article("2"), article("3"),
        )
        ingest_file(self.root / "pubmed26n0001.xml", self.database)
        self.assertEqual(
            fetch_document(self.database, "1")["editorial"]["status"],
            "retracted",
        )
        self.assertEqual(fetch_document(self.database, "2")["editorial"]["status"], "concern")
        self.assertEqual(fetch_document(self.database, "3")["editorial"]["status"], "corrected")
        self.assertEqual(
            fetch_document(self.database, "901")["editorial"]["status"],
            "retraction_notice",
        )
        self.assertEqual(
            fetch_document(self.database, "902")["editorial"]["status"],
            "concern_notice",
        )
        self.assertEqual(
            fetch_document(self.database, "903")["editorial"]["status"],
            "correction_notice",
        )

    def test_relationship_without_pmid_is_preserved_and_classified_by_type(self) -> None:
        self._xml(
            article(
                "901",
                relationship("RetractionOf"),
                "<PublicationType>Retraction Notice</PublicationType>",
            )
        )
        ingest_file(self.root / "pubmed26n0001.xml", self.database)
        editorial = fetch_document(self.database, "901")["editorial"]
        self.assertEqual(editorial["status"], "retraction_notice")
        self.assertEqual(editorial["notices"][0]["pmid"], "")

    def test_unknown_ref_type_is_preserved_for_future_audit(self) -> None:
        self._xml(article("1", relationship("FutureNlmRelation", "2")))
        ingest_file(self.root / "pubmed26n0001.xml", self.database)
        editorial = fetch_document(self.database, "1")["editorial"]
        self.assertEqual(editorial["status"], "no_notice")
        self.assertEqual(editorial["notices"][0]["type"], "FutureNlmRelation")

    def test_direct_and_reverse_links_survive_arrival_order(self) -> None:
        self._xml(article("9", relationship("RetractionOf", "1")))
        ingest_file(self.root / "pubmed26n0001.xml", self.database)
        self._xml(article("1"), name="pubmed26in0001.xml")
        ingest_file(self.root / "pubmed26in0001.xml", self.database)
        self.assertEqual(fetch_document(self.database, "1")["editorial"]["status"], "retracted")

    def test_deleting_notice_source_removes_only_its_outgoing_link(self) -> None:
        self._xml(
            article("1"), article("9", relationship("RetractionOf", "1")),
        )
        ingest_file(self.root / "pubmed26n0001.xml", self.database)
        deletion = self.root / "pubmed26in0001.xml"
        deletion.write_text(
            "<PubmedArticleSet><DeleteCitation><PMID>9</PMID></DeleteCitation>"
            "</PubmedArticleSet>",
            encoding="utf-8",
        )
        ingest_file(deletion, self.database)
        self.assertEqual(
            fetch_document(self.database, "1")["editorial"]["status"],
            "no_notice",
        )

    def test_editorial_status_is_attached_to_search_and_evidence(self) -> None:
        self._xml(article("1", relationship("RetractionIn", "2")))
        ingest_file(self.root / "pubmed26n0001.xml", self.database)
        hits = search(self.database, "Editorial notice")
        self.assertEqual(hits[0]["editorial_status"], "retracted")
        evidence = verify_evidence(self.database, "1", "Evidence text")
        self.assertTrue(evidence["quote_found"])
        self.assertEqual(evidence["editorial"]["status"], "retracted")

    def test_unknown_is_distinct_from_verified_no_notice(self) -> None:
        self._xml(article("1"))
        ingest_file(self.root / "pubmed26n0001.xml", self.database)
        self.assertEqual(fetch_document(self.database, "1")["editorial"]["status"], "no_notice")
        connection = sqlite3.connect(self.database)
        try:
            connection.execute("DELETE FROM docs_notices")
            connection.commit()
            self.assertEqual(editorial_status(connection, "1")["status"], "unknown")
        finally:
            connection.close()

    def test_old_database_without_notice_tables_fails_closed(self) -> None:
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        self.assertEqual(editorial_status(connection, "1")["status"], "unknown")

    def test_batched_lookup_handles_more_than_one_sqlite_parameter_batch(self) -> None:
        self._xml(*(article(str(i)) for i in range(1, 425)))
        ingest_file(self.root / "pubmed26n0001.xml", self.database)
        connection = sqlite3.connect(self.database)
        try:
            results = editorial_statuses(connection, [str(i) for i in range(1, 425)] + ["1"])
            self.assertEqual(len(results), 424)
            self.assertTrue(all(value["status"] == "no_notice" for value in results.values()))
        finally:
            connection.close()

    def test_coordinated_update_path_records_and_removes_notices(self) -> None:
        baseline = self._xml(
            article("1"), article("9", relationship("RetractionOf", "1")),
        )
        store = SnapshotStore(self.root / "snapshots")
        run_ingestion(store, [baseline], verify_md5=False)
        self.assertEqual(
            fetch_document(store.active_path(), "1")["editorial"]["status"],
            "retracted",
        )
        update = self.root / "pubmed26in0001.xml"
        update.write_text(
            "<PubmedArticleSet><DeleteCitation><PMID>9</PMID></DeleteCitation>"
            "</PubmedArticleSet>",
            encoding="utf-8",
        )
        run_ingestion(store, [update], verify_md5=False)
        self.assertEqual(
            fetch_document(store.active_path(), "1")["editorial"]["status"],
            "no_notice",
        )


if __name__ == "__main__":
    unittest.main()

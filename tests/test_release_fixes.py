"""Release-fix evidence tests: each defect from the review register is pinned
here by an executable check, so a regression fails the suite instead of
waiting for the next audit. Register IDs refer to
CODE_DEFECT_REVIEW_2026-12-27.md (NEW-1..NEW-7; NEW-3/NEW-5 live elsewhere).
"""
import sqlite3
import tempfile
import unittest
from pathlib import Path

from spark.ingest import ingest_file, iter_pubmed_records
from spark.integrity import validate_snapshot
from spark.provenance import source_history, verify_evidence
from spark.snapshot_manager import SnapshotStore
from spark.update_coordinator import run_ingestion

_ARTICLE = (
    "<PubmedArticle><MedlineCitation><PMID>{pmid}</PMID><Article>"
    "<ArticleTitle>{title}</ArticleTitle>"
    "<Abstract><AbstractText>{abstract}</AbstractText></Abstract>"
    "</Article></MedlineCitation></PubmedArticle>"
)
_BAD_PMID_ARTICLE = (
    "<PubmedArticle><MedlineCitation><PMID>x</PMID><Article>"
    "<ArticleTitle>bad</ArticleTitle></Article></MedlineCitation>"
    "</PubmedArticle>"
)


def _article(pmid: str, title: str, abstract: str) -> str:
    return _ARTICLE.format(pmid=pmid, title=title, abstract=abstract)


def _check(report, name: str):
    return next(check for check in report.checks if check.name == name)


class LegacyProvenanceTests(unittest.TestCase):
    """NEW-1: the legacy path records source history like the coordinator."""

    def test_legacy_ingest_records_source_history(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "pubmed25n0001.xml"
            source.write_text(
                "<PubmedArticleSet>" + _article("111", "Title one", "Abstract one.")
                + "</PubmedArticleSet>",
                encoding="utf-8",
            )
            database = Path(directory) / "legacy.db"
            ingest_file(source, database)
            events = source_history(database, "111")
            size = source.stat().st_size
        self.assertEqual([event["action"] for event in events], ["upsert"])
        self.assertEqual([event["source_file"] for event in events], ["pubmed25n0001.xml"])
        self.assertEqual([event["source_kind"] for event in events], ["baseline"])
        self.assertEqual([event["source_release"] for event in events], ["25"])
        self.assertEqual([event["source_sequence"] for event in events], [1])
        self.assertEqual(len(str(events[0]["source_sha256"])), 64)
        self.assertEqual(events[0]["source_size_bytes"], size)
        self.assertEqual(len(str(events[0]["content_sha256"])), 64)

    def test_legacy_delete_records_history_with_prior_hash(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            baseline = Path(directory) / "pubmed25n0001.xml"
            baseline.write_text(
                "<PubmedArticleSet>"
                + _article("111", "Keep", "Abstract keep.")
                + _article("222", "Drop", "Abstract drop.")
                + "</PubmedArticleSet>",
                encoding="utf-8",
            )
            database = Path(directory) / "legacy.db"
            ingest_file(baseline, database)
            update = Path(directory) / "pubmed25in0001.xml"
            update.write_text(
                "<PubmedArticleSet><DeleteCitation><PMID>222</PMID></DeleteCitation>"
                "</PubmedArticleSet>",
                encoding="utf-8",
            )
            ingest_file(update, database)
            events = source_history(database, "222")
        self.assertEqual([event["action"] for event in events], ["upsert", "delete"])
        self.assertEqual(events[-1]["source_file"], "pubmed25in0001.xml")
        self.assertEqual(events[-1]["content_sha256"], events[0]["content_sha256"])

    def test_unrecognized_filename_ingests_as_unknown_origin(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "probe.xml"
            source.write_text(
                "<PubmedArticleSet>" + _article("333", "Title", "Abstract.")
                + "</PubmedArticleSet>",
                encoding="utf-8",
            )
            database = Path(directory) / "legacy.db"
            ingest_file(source, database)
            events = source_history(database, "333")
        self.assertEqual(events[0]["source_kind"], "unknown")
        self.assertEqual(events[0]["source_release"], "")
        self.assertEqual(events[0]["source_sequence"], 0)


class RejectionPositionTests(unittest.TestCase):
    """NEW-2: legacy ``position`` is the article position, as in the coordinator."""

    def test_legacy_rejection_positions_are_article_positions(self) -> None:
        xml = (
            "<PubmedArticleSet>"
            + _article("1", "ok one", "Abstract one.")
            + _BAD_PMID_ARTICLE
            + _article("2", "", "")
            + _article("3", "ok three", "Abstract three.")
            + "</PubmedArticleSet>"
        )
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "a.xml"
            source.write_text(xml, encoding="utf-8")
            database = Path(directory) / "a.db"
            ingest_file(source, database)
            connection = sqlite3.connect(database)
            rows = connection.execute(
                "SELECT position, pmid, reason FROM rejected_records ORDER BY position"
            ).fetchall()
            connection.close()
        self.assertEqual(
            rows,
            [
                (2, "x", "missing or invalid PMID"),
                (3, "2", "empty title and abstract"),
            ],
        )


class PathParityTests(unittest.TestCase):
    """NEW-1: both ingestion paths produce equivalent provenance for one file."""

    def test_history_and_rejections_match_across_paths(self) -> None:
        xml = (
            "<PubmedArticleSet>"
            + _article("111", "Keep", "Abstract keep.")
            + _BAD_PMID_ARTICLE
            + _article("222", "", "")
            + _article("333", "Last", "Abstract last.")
            + "</PubmedArticleSet>"
        )
        history_fields = (
            "pmid", "action", "content_sha256", "source_file", "source_kind",
            "source_release", "source_sequence", "source_sha256", "source_size_bytes",
        )
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "pubmed25n0001.xml"
            source.write_text(xml, encoding="utf-8")
            legacy_db = Path(directory) / "legacy.db"
            ingest_file(source, legacy_db)
            store = SnapshotStore(Path(directory) / "store")
            run_ingestion(store, [source])
            coordinated = store.active_path()
            self.assertIsNotNone(coordinated)

            def projection(database, table, fields, order):
                connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
                try:
                    return connection.execute(
                        f"SELECT {fields} FROM {table} ORDER BY {order}"
                    ).fetchall()
                finally:
                    connection.close()

            legacy_docs = projection(legacy_db, "docs", "pmid, content_sha256", "pmid")
            coordinated_docs = projection(
                coordinated, "docs", "pmid, content_sha256", "pmid"
            )
            legacy_history = projection(
                legacy_db, "record_source_history", ", ".join(history_fields), "pmid, id"
            )
            coordinated_history = projection(
                coordinated, "record_source_history", ", ".join(history_fields), "pmid, id"
            )
            legacy_rejections = projection(
                legacy_db, "rejected_records", "position, pmid, reason", "position"
            )
            coordinated_rejections = projection(
                coordinated, "rejected_records", "position, pmid, reason", "position"
            )
        self.assertEqual(legacy_docs, coordinated_docs)
        self.assertEqual(legacy_history, coordinated_history)
        self.assertEqual(legacy_rejections, coordinated_rejections)


class EvidenceContractTests(unittest.TestCase):
    """NEW-4: unreadable or wrong-schema databases raise the documented error."""

    def test_verify_evidence_rejects_schemaless_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "schemaless.db"
            sqlite3.connect(database).close()
            with self.assertRaises(ValueError):
                verify_evidence(database, "1", "quote")

    def test_verify_evidence_rejects_non_sqlite_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "garbage.db"
            database.write_bytes(b"definitely not a sqlite database")
            with self.assertRaises(ValueError):
                verify_evidence(database, "1", "quote")


class SourceHistoryColumnGuardTests(unittest.TestCase):
    """NEW-7: a deviating history schema is reported, not crashed into."""

    def test_missing_columns_raise_runtime_error(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "old-schema.db"
            connection = sqlite3.connect(database)
            connection.execute(
                "CREATE TABLE record_source_history (id INTEGER PRIMARY KEY, pmid TEXT)"
            )
            connection.close()
            with self.assertRaises(RuntimeError) as context:
                source_history(database, "1")
        self.assertIn("missing expected columns", str(context.exception))


class ContentGateSampleTests(unittest.TestCase):
    """NEW-6: the content gate can be bounded by a deterministic sample."""

    def _build_database(self, directory: Path) -> Path:
        # Two-digit PMIDs keep ORDER BY pmid (text) aligned with numeric order,
        # so the sampled rows are predictable.
        articles = "".join(
            _article(str(pmid), f"Title {pmid}", f"Abstract {pmid}.")
            for pmid in range(11, 21)
        )
        source = directory / "pubmed25n0001.xml"
        source.write_text("<PubmedArticleSet>" + articles + "</PubmedArticleSet>", encoding="utf-8")
        database = directory / "index.db"
        ingest_file(source, database)
        return database

    def test_sampled_gate_catches_sampled_mismatch_and_reports_coverage(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._build_database(Path(directory))
            # targets for 3 samples over 10 docs: indices {0, 3, 6} -> pmids 11, 14, 17
            connection = sqlite3.connect(database)
            connection.execute(
                "UPDATE docs_fts SET abstract='drifted text' WHERE rowid=14"
            )
            connection.commit()
            connection.close()
            sampled = validate_snapshot(database, content_sample_size=3)
            full = validate_snapshot(database)
        sampled_check = _check(sampled, "fts_content_alignment")
        self.assertFalse(sampled_check.ok)
        self.assertIn("sampled=3 of 10", sampled_check.detail)
        self.assertIn("14: mismatched", sampled_check.detail)
        self.assertFalse(_check(full, "fts_content_alignment").ok)
        self.assertIn("checked=10", _check(full, "fts_content_alignment").detail)

    def test_unsampled_mismatch_passes_the_sampled_gate(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._build_database(Path(directory))
            connection = sqlite3.connect(database)
            connection.execute(
                "UPDATE docs_fts SET abstract='drifted text' WHERE rowid=15"
            )
            connection.commit()
            connection.close()
            sampled = validate_snapshot(database, content_sample_size=3)
            full = validate_snapshot(database)
        self.assertTrue(_check(sampled, "fts_content_alignment").ok)
        self.assertFalse(_check(full, "fts_content_alignment").ok)

    def test_sample_size_at_or_above_total_is_a_full_scan(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._build_database(Path(directory))
            report = validate_snapshot(database, content_sample_size=50)
        check = _check(report, "fts_content_alignment")
        self.assertTrue(check.ok)
        self.assertIn("checked=10", check.detail)

    def test_invalid_sample_size_fails_the_check(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = self._build_database(Path(directory))
            report = validate_snapshot(database, content_sample_size=0)
        check = _check(report, "fts_content_alignment")
        self.assertFalse(check.ok)
        self.assertIn("content_sample_size", check.detail)


class StreamContractTests(unittest.TestCase):
    def test_iter_pubmed_records_strips_internal_position(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "a.xml"
            source.write_text(
                "<PubmedArticleSet>" + _article("111", "Title", "Abstract.")
                + "</PubmedArticleSet>",
                encoding="utf-8",
            )
            records = list(iter_pubmed_records(source))
        self.assertEqual(len(records), 1)
        self.assertEqual(
            set(records[0].keys()),
            {"pmid", "title", "abstract", "doi", "pmcid", "mesh"},
        )


if __name__ == "__main__":
    unittest.main()

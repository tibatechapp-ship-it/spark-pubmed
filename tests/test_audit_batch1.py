"""Regression tests for batch-1 engineering audit fixes (SPK-002/003/005/012)."""
from __future__ import annotations

import gzip
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from spark import ingest, integrity, snapshot_manager, update_coordinator


def _write_gz(path: Path, body: str) -> Path:
    with gzip.open(path, "wb") as handle:
        handle.write(body.encode("utf-8"))
    return path


class TestIntegrityRowidLookup(unittest.TestCase):
    """SPK-002: full alignment must use docs_fts rowid, not unindexed pmid."""

    def test_full_content_alignment_uses_rowid_index(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "index.db"
            conn = sqlite3.connect(db)
            try:
                ingest.initialize_database(conn)
                plan = list(
                    conn.execute(
                        "EXPLAIN QUERY PLAN "
                        "SELECT d.pmid, f.pmid FROM docs AS d "
                        "LEFT JOIN docs_fts AS f ON f.rowid = CAST(d.pmid AS INTEGER)"
                    )
                )
                details = " ".join(str(row[3]) for row in plan)
                self.assertIn("VIRTUAL TABLE INDEX 0:=", details)
            finally:
                conn.close()

    def test_full_content_alignment_catches_rowid_pmid_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            xml = _write_gz(
                root / "pubmed26n0001.xml.gz",
                "<PubmedArticleSet>"
                "<PubmedArticle><MedlineCitation><PMID>1</PMID><Article>"
                "<ArticleTitle>T1</ArticleTitle>"
                "<Abstract><AbstractText>A1</AbstractText></Abstract>"
                "</Article></MedlineCitation></PubmedArticle>"
                "</PubmedArticleSet>",
            )
            db = root / "index.db"
            ingest.ingest_file(xml, db)
            conn = sqlite3.connect(db)
            try:
                conn.execute("UPDATE docs_fts SET pmid='999' WHERE rowid=1")
                conn.commit()
            finally:
                conn.close()
            report = integrity.validate_snapshot(db, expected_docs=1, content_sample_size=None)
            self.assertFalse(report.ok)


class TestLegacyIngestSingleHandleAndDeletes(unittest.TestCase):
    """SPK-003 & SPK-005: single-handle hash/parse and safe DeleteCitation handling."""

    def test_legacy_ingest_detects_in_place_replacement_during_parse(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            xml = _write_gz(
                root / "pubmed26n0001.xml.gz",
                "<PubmedArticleSet>"
                "<PubmedArticle><MedlineCitation><PMID>10</PMID><Article>"
                "<ArticleTitle>Original</ArticleTitle>"
                "<Abstract><AbstractText>Clean.</AbstractText></Abstract>"
                "</Article></MedlineCitation></PubmedArticle>"
                "</PubmedArticleSet>",
            )
            db = root / "legacy.db"
            real_iter = ingest.iter_pubmed_stream

            def swap_during_parse(*args, **kwargs):
                for event in real_iter(*args, **kwargs):
                    replacement = root / "replacement.xml.gz"
                    _write_gz(
                        replacement,
                        "<PubmedArticleSet>"
                        "<PubmedArticle><MedlineCitation><PMID>10</PMID><Article>"
                        "<ArticleTitle>SWAPPED</ArticleTitle>"
                        "<Abstract><AbstractText>Tampered.</AbstractText></Abstract>"
                        "</Article></MedlineCitation></PubmedArticle>"
                        "</PubmedArticleSet>",
                    )
                    os.replace(replacement, xml)
                    yield event

            with mock.patch.object(ingest, "iter_pubmed_stream", side_effect=swap_during_parse):
                with self.assertRaisesRegex(ValueError, "source identity changed"):
                    ingest.ingest_file(xml, db)

            conn = sqlite3.connect(db)
            try:
                count = conn.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
                self.assertEqual(count, 0)
            finally:
                conn.close()

    def test_legacy_ingest_records_invalid_delete_pmid_without_crashing(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            xml = _write_gz(
                root / "pubmed26n0001.xml.gz",
                "<PubmedArticleSet>"
                "<PubmedArticle><MedlineCitation><PMID>1</PMID><Article>"
                "<ArticleTitle>Valid</ArticleTitle>"
                "<Abstract><AbstractText>Body.</AbstractText></Abstract>"
                "</Article></MedlineCitation></PubmedArticle>"
                "<DeleteCitation><PMID>abc</PMID><PMID>2</PMID></DeleteCitation>"
                "</PubmedArticleSet>",
            )
            db = root / "del.db"
            counters = ingest.ingest_file(xml, db)
            self.assertEqual(counters["imported"], 1)
            self.assertEqual(counters["deleted"], 1)
            self.assertEqual(counters["rejected_invalid"], 1)
            conn = sqlite3.connect(db)
            try:
                rows = conn.execute("SELECT pmid, reason FROM rejected_records").fetchall()
                self.assertEqual(rows, [("abc", ingest.INVALID_PMID_REASON)])
            finally:
                conn.close()

    def test_coordinator_records_invalid_delete_pmid_and_applies_valid(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            xml = _write_gz(
                root / "pubmed26n0001.xml.gz",
                "<PubmedArticleSet>"
                "<PubmedArticle><MedlineCitation><PMID>1</PMID><Article>"
                "<ArticleTitle>Valid</ArticleTitle>"
                "<Abstract><AbstractText>Body.</AbstractText></Abstract>"
                "</Article></MedlineCitation></PubmedArticle>"
                "<DeleteCitation><PMID>abc</PMID><PMID>2</PMID></DeleteCitation>"
                "</PubmedArticleSet>",
            )
            store = snapshot_manager.SnapshotStore(root / "store")
            result = update_coordinator.run_ingestion(store, [xml], verify_md5=False)
            self.assertTrue(result.promoted)
            self.assertEqual(result.records["rejected_invalid"], 1)
            self.assertEqual(result.records["new"], 1)
            active = store.active_path()
            assert active is not None
            conn = sqlite3.connect(active)
            try:
                rows = conn.execute("SELECT pmid, reason FROM rejected_records").fetchall()
                self.assertEqual(rows, [("abc", ingest.INVALID_PMID_REASON)])
            finally:
                conn.close()

    def test_coordinator_rejects_file_with_only_invalid_delete(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            xml = _write_gz(
                root / "pubmed26n0001.xml.gz",
                "<PubmedArticleSet>"
                "<DeleteCitation><PMID>abc</PMID></DeleteCitation>"
                "</PubmedArticleSet>",
            )
            store = snapshot_manager.SnapshotStore(root / "store")
            with self.assertRaises(update_coordinator.IngestAbortedError):
                update_coordinator.run_ingestion(store, [xml], verify_md5=False)


class TestSnapshotManagerHardening(unittest.TestCase):
    """SPK-012: quarantine uniqueness and read-only rollback validation."""

    def test_quarantine_preserves_both_sidecars_on_collision(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = snapshot_manager.SnapshotStore(root / "store")
            bad = root / "pubmed26n0001.xml.gz"
            bad.write_bytes(b"corrupt")
            first = store.quarantine(bad, "abcdef1234567890", "first reason")
            second = store.quarantine(bad, "abcdef1234567890", "second reason")
            self.assertNotEqual(first, second)
            s1 = first.with_name(first.name + ".rejected.txt").read_text(encoding="utf-8")
            s2 = second.with_name(second.name + ".rejected.txt").read_text(encoding="utf-8")
            self.assertIn("first reason", s1)
            self.assertIn("second reason", s2)

    def test_rollback_validation_handles_read_only_database(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            xml1 = _write_gz(
                root / "pubmed26n0001.xml.gz",
                "<PubmedArticleSet>"
                "<PubmedArticle><MedlineCitation><PMID>1</PMID><Article>"
                "<ArticleTitle>V1</ArticleTitle>"
                "<Abstract><AbstractText>B1.</AbstractText></Abstract>"
                "</Article></MedlineCitation></PubmedArticle>"
                "</PubmedArticleSet>",
            )
            xml2 = _write_gz(
                root / "pubmed26n0002.xml.gz",
                "<PubmedArticleSet>"
                "<PubmedArticle><MedlineCitation><PMID>2</PMID><Article>"
                "<ArticleTitle>V2</ArticleTitle>"
                "<Abstract><AbstractText>B2.</AbstractText></Abstract>"
                "</Article></MedlineCitation></PubmedArticle>"
                "</PubmedArticleSet>",
            )
            store = snapshot_manager.SnapshotStore(root / "store")
            update_coordinator.run_ingestion(store, [xml1], verify_md5=False)
            update_coordinator.run_ingestion(store, [xml2], verify_md5=False)
            gen1_db = store.generation_dir("000001") / snapshot_manager.SNAPSHOT_FILENAME
            os.chmod(gen1_db, 0o444)
            try:
                rolled = store.rollback()
                self.assertEqual(rolled, "000001")
            finally:
                os.chmod(gen1_db, 0o644)

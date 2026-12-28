"""Regression tests for batch-3 schema, Arabic search, BookArticle & labels."""
from __future__ import annotations

import csv
import gzip
import sqlite3
import tempfile
import unittest
from pathlib import Path

from spark import (
    e0_corpus,
    ingest,
    ingest_journal,
    provenance,
    retrieval,
    snapshot_manager,
    update_coordinator,
)


def _write_gz(path: Path, body: str) -> Path:
    with gzip.open(path, "wb") as handle:
        handle.write(body.encode("utf-8"))
    return path


class TestArabicNormalizedSearch(unittest.TestCase):
    def test_arabic_hamza_and_ta_marbuta_match_without_breaking_evidence_offsets(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            xml = _write_gz(
                root / "pubmed26n0001.xml.gz",
                '<?xml version="1.0" encoding="utf-8"?><PubmedArticleSet>'
                "<PubmedArticle><MedlineCitation><PMID>100</PMID><Article>"
                "<ArticleTitle>العلاجُ الدوائي لمرض السكري</ArticleTitle>"
                "<Abstract><AbstractText>"
                "تقييمُ فعالية الأنسولين في علاج داء السكرى."
                "</AbstractText></Abstract>"
                "</Article></MedlineCitation></PubmedArticle>"
                "</PubmedArticleSet>",
            )
            store = snapshot_manager.SnapshotStore(root / "snaps")
            update_coordinator.run_ingestion(store, [xml], verify_md5=False)
            db = store.active_path()
            assert db is not None
            for query in ("الانسولين", "الأنسولين", "فعاليه", "السكري"):
                hits = retrieval.search(db, query, match_mode="and")
                self.assertEqual([h["pmid"] for h in hits], ["100"], query)
            ev = provenance.verify_evidence(db, "100", "فعالية الأنسولين", field="abstract")
            self.assertTrue(ev["quote_found"])
            self.assertTrue(ev["record_integrity_valid"])
            self.assertEqual(ev["start_offset"], 7)
            self.assertEqual(ev["end_offset"], 23)


class TestBookArticlesAndStructuredLabels(unittest.TestCase):
    def test_book_article_and_labeled_abstract_in_both_paths(self) -> None:
        xml_body = (
            "<PubmedArticleSet>"
            "<PubmedArticle><MedlineCitation><PMID>1</PMID><Article>"
            "<ArticleTitle>Structured Trial</ArticleTitle>"
            "<Abstract>"
            '<AbstractText Label="METHODS">Randomized design.</AbstractText>'
            '<AbstractText Label="RESULTS">Improved survival.</AbstractText>'
            "</Abstract></Article></MedlineCitation></PubmedArticle>"
            "<PubmedBookArticle><BookDocument><PMID>2</PMID>"
            "<ArticleTitle>Clinical Chapter</ArticleTitle>"
            "<Abstract><AbstractText>Book summary.</AbstractText></Abstract>"
            "</BookDocument></PubmedBookArticle>"
            "</PubmedArticleSet>"
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            xml = _write_gz(root / "pubmed26n0001.xml.gz", xml_body)
            legacy_db = root / "legacy.db"
            ingest.ingest_file(xml, legacy_db)
            store = snapshot_manager.SnapshotStore(root / "snaps")
            update_coordinator.run_ingestion(store, [xml], verify_md5=False)
            coord_db = store.active_path()
            assert coord_db is not None
            for db in (legacy_db, coord_db):
                conn = sqlite3.connect(db)
                try:
                    rows = dict(conn.execute("SELECT pmid, abstract FROM docs").fetchall())
                    ar_count = conn.execute("SELECT COUNT(*) FROM docs_fts_ar").fetchone()[0]
                finally:
                    conn.close()
                self.assertEqual(
                    rows["1"], "METHODS: Randomized design. RESULTS: Improved survival."
                )
                self.assertEqual(rows["2"], "Book summary.")
                self.assertEqual(ar_count, 0)


class TestJournalConstraintsAndE0RowidLookup(unittest.TestCase):
    def test_journal_enforces_foreign_key_and_unique_applied_sha(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "j.db"
            conn = sqlite3.connect(db)
            try:
                conn.execute("PRAGMA foreign_keys=ON")
                ingest_journal.initialize_journal(conn)
                with self.assertRaises(sqlite3.IntegrityError):
                    conn.execute(
                        "INSERT INTO ingest_files(run_id,filename,kind,release,sequence,"
                        "sha256,status) VALUES(999,'a','baseline','26',1,'sha1','applied')"
                    )
                run_id = ingest_journal.record_run_start(conn, "baseline", 0)
                conn.execute(
                    "INSERT INTO ingest_files(run_id,filename,kind,release,sequence,"
                    "sha256,status) VALUES(?,'a','baseline','26',1,'sha1','applied')",
                    (run_id,),
                )
                with self.assertRaises(sqlite3.IntegrityError):
                    conn.execute(
                        "INSERT INTO ingest_files(run_id,filename,kind,release,sequence,"
                        "sha256,status) VALUES(?,'b','baseline','26',2,'sha1','applied')",
                        (run_id,),
                    )
            finally:
                conn.close()

    def test_e0_corpus_validator_passes_with_rowid_fast_path(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            xml = _write_gz(
                root / "pubmed26n0001.xml.gz",
                "<PubmedArticleSet>"
                "<PubmedArticle><MedlineCitation><PMID>42</PMID><Article>"
                "<ArticleTitle>Anchor</ArticleTitle>"
                "<Abstract><AbstractText>Body.</AbstractText></Abstract>"
                "</Article></MedlineCitation></PubmedArticle>"
                "</PubmedArticleSet>",
            )
            store = snapshot_manager.SnapshotStore(root / "snaps")
            update_coordinator.run_ingestion(store, [xml], verify_md5=False)
            db = store.active_path()
            assert db is not None
            q_csv = root / "queries.csv"
            p_csv = root / "pool.csv"
            with q_csv.open("w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(["query_id", "eligibility_status", "anchor_pmids_restricted"])
                w.writerow(["q1", "eligible", "42"])
            with p_csv.open("w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(["query_id", "pmid"])
                w.writerow(["q1", "42"])
            report = e0_corpus.validate_e0_corpus(db, q_csv, p_csv)
            self.assertTrue(report["ok"])
            self.assertEqual(report["missing_from_fts"], [])
            # Missing numeric PMID is detected cleanly via the rowid fast path
            q2 = root / "queries2.csv"
            p2 = root / "pool2.csv"
            with q2.open("w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(["query_id", "eligibility_status", "anchor_pmids_restricted"])
                w.writerow(["q1", "eligible", "42;99999"])
            with p2.open("w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(["query_id", "pmid"])
                w.writerow(["q1", "42"])
                w.writerow(["q1", "99999"])
            missing_report = e0_corpus.validate_e0_corpus(db, q2, p2)
            self.assertFalse(missing_report["ok"])
            self.assertEqual(missing_report["missing_from_fts"], ["99999"])
            # Non-numeric PMID in pool CSV is rejected up front
            with p_csv.open("a", newline="", encoding="utf-8") as fh:
                csv.writer(fh).writerow(["q1", "not-a-number"])
            with self.assertRaises(ValueError):
                e0_corpus.validate_e0_corpus(db, q_csv, p_csv)

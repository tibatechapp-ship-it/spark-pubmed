"""Audit-v3 phase-1 hardening re-implemented on the recovered main line.

G-060's usable-events guard already landed on main (commit 05a39a3) with the
all-empty contract in tests/test_audit_fixes.py; this module adds the parity
regression test and protects the absent-deletes contract. The two items that
never reached any remote branch are restored here: rejected_invalid
accounting with the journal v2 column (G-061) and the coordinator-default
CLI ingest (G-062).
"""
from __future__ import annotations

import gzip
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from spark.ingest import ingest_file
from spark.ingest_journal import JOURNAL_SCHEMA_VERSION, initialize_journal
from spark.snapshot_manager import SnapshotStore
from spark.update_coordinator import (
    IngestAbortedError,
    resolve_database,
    run_ingestion,
)

REPO = Path(__file__).resolve().parent.parent


def _article(pmid: str, title: str, abstract: str) -> str:
    return f"""  <PubmedArticle>
    <MedlineCitation>
      <PMID>{pmid}</PMID>
      <Article>
        <ArticleTitle>{title}</ArticleTitle>
        <Abstract><AbstractText>{abstract}</AbstractText></Abstract>
      </Article>
    </MedlineCitation>
  </PubmedArticle>"""


def _article_no_pmid(title: str) -> str:
    """A structurally valid PubmedArticle whose record validation fails."""
    return f"""  <PubmedArticle>
    <MedlineCitation>
      <Article>
        <ArticleTitle>{title}</ArticleTitle>
        <Abstract><AbstractText>orphan body</AbstractText></Abstract>
      </Article>
    </MedlineCitation>
  </PubmedArticle>"""


def _xml(*articles: str, deletes: tuple[str, ...] = ()) -> bytes:
    delete_block = ""
    if deletes:
        pmids = "".join(f"    <PMID>{pmid}</PMID>\n" for pmid in deletes)
        delete_block = f"  <DeleteCitation>\n{pmids}  </DeleteCitation>\n"
    body = '<?xml version="1.0"?>\n<PubmedArticleSet>\n'
    body += "".join(article + "\n" for article in articles)
    body += delete_block + "</PubmedArticleSet>\n"
    return body.encode("utf-8")


def _write_gz(path: Path, data: bytes) -> Path:
    with gzip.open(path, "wb") as stream:
        stream.write(data)
    return path


def _docs(database: Path) -> set[str]:
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
        return {row[0] for row in connection.execute("SELECT pmid FROM docs")}
    finally:
        connection.close()


class HardeningTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)
        self.store = SnapshotStore(self.root / "store")

    def _source(self, name: str, data: bytes) -> Path:
        return _write_gz(self.root / name, data)


class TestInvalidRecordsFailClosed(HardeningTestBase):
    """G-061: PMID-less articles are counted, not silently dropped."""

    def test_mixed_file_applies_and_counts_invalid_in_journal(self) -> None:
        mixed = self._source(
            "pubmed26n0001.xml.gz",
            _xml(
                _article("111", "Solid record", "Usable abstract."),
                _article_no_pmid("Orphan citation"),
            ),
        )
        result = run_ingestion(self.store, [mixed])
        self.assertEqual(result.records["rejected_invalid"], 1)
        self.assertEqual(result.records["upserted"], 1)
        self.assertEqual(_docs(self.store.active_path()), {"111"})
        connection = sqlite3.connect(f"file:{self.store.active_path()}?mode=ro", uri=True)
        try:
            row = connection.execute(
                "SELECT records_upserted, records_rejected_invalid "
                "FROM ingest_files WHERE status='applied'"
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(row, (1, 1))

    def test_invalid_only_file_fails_closed_on_both_paths(self) -> None:
        invalid_only = self._source(
            "pubmed26n0001.xml.gz",
            _xml(_article_no_pmid("First orphan"), _article_no_pmid("Second orphan")),
        )
        with self.assertRaises(IngestAbortedError) as coordinator_error:
            run_ingestion(self.store, [invalid_only])
        self.assertIn("rejected_invalid=2", str(coordinator_error.exception))
        # legacy parity: same input, distinct fail-closed message
        plain_db = self.root / "plain.sqlite3"
        with self.assertRaises(ValueError) as legacy_error:
            ingest_file(invalid_only, plain_db)
        self.assertIn("rejected as invalid", str(legacy_error.exception))

    def test_legacy_returns_rejected_invalid_counter(self) -> None:
        mixed = self._source(
            "pubmed26n0003.xml.gz",
            _xml(
                _article("222", "Legacy record", "Usable abstract."),
                _article_no_pmid("Orphan citation"),
            ),
        )
        counters = ingest_file(mixed, self.root / "legacy.sqlite3")
        self.assertEqual(counters["rejected_invalid"], 1)
        self.assertEqual(counters["imported"], 1)


class TestJournalV2Migration(HardeningTestBase):
    """G-061: v1 journals gain the rejected_invalid column in place."""

    def test_migration_adds_column_to_v1_journal(self) -> None:
        db_path = self.root / "v1journal.sqlite3"
        connection = sqlite3.connect(db_path)
        try:
            # a v1-era journal: same shape, no records_rejected_invalid column
            connection.executescript(
                """
                CREATE TABLE ingest_files (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    run_id INTEGER NOT NULL,
                    filename TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    release TEXT NOT NULL,
                    sequence INTEGER NOT NULL,
                    sha256 TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    detail TEXT NOT NULL DEFAULT '',
                    records_upserted INTEGER NOT NULL DEFAULT 0,
                    records_new INTEGER NOT NULL DEFAULT 0,
                    records_revised INTEGER NOT NULL DEFAULT 0,
                    records_deleted INTEGER NOT NULL DEFAULT 0,
                    records_skipped_empty INTEGER NOT NULL DEFAULT 0,
                    started_at TEXT NOT NULL DEFAULT '',
                    finished_at TEXT NOT NULL DEFAULT ''
                );
                INSERT INTO ingest_files(
                    run_id, filename, kind, release, sequence, sha256,
                    status, records_upserted)
                VALUES (1, 'pubmed25n0001.xml.gz', 'baseline', '25', 1, 'abc', 'applied', 5);
                """
            )
            connection.execute("PRAGMA user_version=1")
            connection.commit()
            initialize_journal(connection)
            columns = {row[1] for row in connection.execute("PRAGMA table_info(ingest_files)")}
            self.assertIn("records_rejected_invalid", columns)
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            self.assertEqual(version, JOURNAL_SCHEMA_VERSION)
            preserved = connection.execute(
                "SELECT filename, records_upserted, records_rejected_invalid "
                "FROM ingest_files"
            ).fetchall()
            self.assertEqual(preserved, [("pubmed25n0001.xml.gz", 5, 0)])
        finally:
            connection.close()


class TestZeroAcceptParity(HardeningTestBase):
    """G-060 regression guard: both paths reject all-empty files alike, and
    the established absent-PMID-deletes contract stays intact."""

    def test_all_empty_file_fails_closed_on_both_paths(self) -> None:
        all_empty = self._source(
            "pubmed26n0004.xml.gz",
            _xml(_article("111", "", ""), _article("222", "", "")),
        )
        with self.assertRaises(IngestAbortedError):
            run_ingestion(self.store, [all_empty])
        plain_db = self.root / "plain.sqlite3"
        with self.assertRaises(ValueError):
            ingest_file(all_empty, plain_db)

    def test_absent_pmid_deletes_still_succeed_and_tombstone(self) -> None:
        baseline = self._source(
            "pubmed25n0001.xml.gz",
            _xml(_article("111", "Baseline record", "Usable abstract.")),
        )
        run_ingestion(self.store, [baseline])
        absent_deletes = self._source("pubmed25in0001.xml.gz", _xml(deletes=("999",)))
        result = run_ingestion(self.store, [absent_deletes])
        self.assertTrue(result.promoted)
        self.assertEqual(result.records["deleted"], 0)
        self.assertEqual(_docs(self.store.active_path()), {"111"})


class TestCommandLineCoordinator(HardeningTestBase):
    """G-062: spark ingest routes through the coordinator by default."""

    def _run_cli(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "spark.cli", "ingest", *arguments],
            cwd=REPO,
            capture_output=True,
            text=True,
        )

    def test_ingest_routes_through_coordinator_and_journals(self) -> None:
        baseline = self._source(
            "pubmed25n0001.xml.gz",
            _xml(_article("111", "Coordinated record", "Usable abstract.")),
        )
        self.store.root.mkdir(parents=True, exist_ok=True)
        finished = self._run_cli(str(baseline), "--db", str(self.store.root))
        self.assertEqual(finished.returncode, 0, finished.stderr[-400:])
        self.assertEqual(_docs(self.store.active_path()), {"111"})
        connection = sqlite3.connect(f"file:{self.store.active_path()}?mode=ro", uri=True)
        try:
            rows = connection.execute(
                "SELECT filename, status FROM ingest_files WHERE status='applied'"
            ).fetchall()
        finally:
            connection.close()
        self.assertEqual(rows, [("pubmed25n0001.xml.gz", "applied")])

    def test_ingest_legacy_flag_writes_plain_database(self) -> None:
        baseline = self._source(
            "pubmed25n0001.xml.gz",
            _xml(_article("222", "Legacy record", "Usable abstract.")),
        )
        plain_db = self.root / "plain.sqlite3"
        finished = self._run_cli(str(baseline), "--db", str(plain_db), "--legacy")
        self.assertEqual(finished.returncode, 0, finished.stderr[-400:])
        self.assertEqual(_docs(plain_db), {"222"})
        connection = sqlite3.connect(f"file:{plain_db}?mode=ro", uri=True)
        try:
            tables = {
                row[0]
                for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
        finally:
            connection.close()
        self.assertNotIn("ingest_files", tables)

    def test_resolve_database_variants(self) -> None:
        baseline = self._source(
            "pubmed25n0001.xml.gz",
            _xml(_article("333", "Store record", "Usable abstract.")),
        )
        run_ingestion(self.store, [baseline])
        self.assertEqual(resolve_database(self.store.root), self.store.root)
        inside_generation = self.store.active_path()
        self.assertEqual(resolve_database(inside_generation), self.store.root)
        self.assertIsNone(resolve_database(self.root / "plain.sqlite3"))


if __name__ == "__main__":
    unittest.main()

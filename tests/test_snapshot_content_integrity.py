"""Regression tests for the P0 snapshot content-integrity gates."""
from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from spark.integrity import validate_snapshot


def _record_digest(pmid: str, title: str, abstract: str, mesh: list[str]) -> str:
    payload = json.dumps(
        [pmid, title, abstract, "", "", mesh],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()
    return hashlib.sha256(payload).hexdigest()


def _database(path: Path) -> None:
    with sqlite3.connect(path) as connection:
        connection.executescript(
            """
            CREATE TABLE docs (
                pmid TEXT PRIMARY KEY, title TEXT NOT NULL, abstract TEXT NOT NULL,
                doi TEXT NOT NULL DEFAULT '', pmcid TEXT NOT NULL DEFAULT '',
                mesh_json TEXT NOT NULL DEFAULT '[]', content_sha256 TEXT NOT NULL
            );
            CREATE VIRTUAL TABLE docs_fts USING fts5(pmid UNINDEXED, title, abstract, mesh);
            CREATE TABLE deletion_ledger (
                pmid TEXT PRIMARY KEY, source_file TEXT NOT NULL, deleted_at_utc TEXT NOT NULL
            );
            CREATE TABLE ingest_runs (finished_at TEXT NOT NULL DEFAULT '');
            CREATE TABLE ingest_files (
                finished_at TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'complete'
            );
            """
        )
        mesh = ["Heart Diseases"]
        connection.execute(
            "INSERT INTO docs VALUES (?, ?, ?, '', '', ?, ?)",
            ("1001", "Cardiac treatment", "Patients received therapy.", json.dumps(mesh),
             _record_digest("1001", "Cardiac treatment", "Patients received therapy.", mesh)),
        )
        connection.execute(
            "INSERT INTO docs_fts(pmid,title,abstract,mesh) VALUES(?,?,?,?)",
            ("1001", "Cardiac treatment", "Patients received therapy.", "Heart Diseases"),
        )


class SnapshotContentIntegrityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.database = Path(self.temp.name) / "spark.db"
        _database(self.database)

    def test_valid_snapshot_passes_both_new_p0_gates(self) -> None:
        report = validate_snapshot(self.database, expected_docs=1)
        checks = {check.name: check for check in report.checks}
        self.assertTrue(
            checks["fts_content_alignment"].ok,
            checks["fts_content_alignment"].detail,
        )
        self.assertTrue(
            checks["deletion_exclusivity"].ok,
            checks["deletion_exclusivity"].detail,
        )

    def test_stale_fts_fields_are_rejected_even_when_pmid_counts_match(self) -> None:
        corruptions = {
            "title": "Stale title that is still indexed",
            "abstract": "Stale abstract that is still indexed",
            "mesh": "Stale MeSH term",
        }
        for field, stale_value in corruptions.items():
            with self.subTest(field=field):
                with sqlite3.connect(self.database) as connection:
                    connection.execute(
                        f"UPDATE docs_fts SET {field}=? WHERE pmid=?",
                        (stale_value, "1001"),
                    )
                report = validate_snapshot(self.database, expected_docs=1)
                checks = {check.name: check for check in report.checks}
                self.assertFalse(checks["fts_content_alignment"].ok)
                self.assertIn("1001", checks["fts_content_alignment"].detail)
                self.assertFalse(report.ok)
                with sqlite3.connect(self.database) as connection:
                    connection.execute(
                        f"UPDATE docs_fts SET {field}=? WHERE pmid=?",
                        (
                            {
                                "title": "Cardiac treatment",
                                "abstract": "Patients received therapy.",
                                "mesh": "Heart Diseases",
                            }[field],
                            "1001",
                        ),
                    )

    def test_active_document_and_tombstone_conflict_is_rejected(self) -> None:
        with sqlite3.connect(self.database) as connection:
            connection.execute(
                "INSERT INTO deletion_ledger VALUES (?, ?, ?)",
                ("1001", "update.xml.gz", "2026-12-27T00:00:00+00:00"),
            )
        report = validate_snapshot(self.database, expected_docs=1)
        checks = {check.name: check for check in report.checks}
        self.assertFalse(checks["deletion_exclusivity"].ok)
        self.assertIn("1001", checks["deletion_exclusivity"].detail)
        self.assertFalse(report.ok)


if __name__ == "__main__":
    unittest.main()

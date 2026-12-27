"""Tests for read-only validation of E0 anchors against an imported corpus."""
from __future__ import annotations

from pathlib import Path

import csv
import sqlite3
import tempfile
import unittest

from spark.e0_corpus import validate_e0_corpus


QUERY_COLUMNS = ["query_id", "eligibility_status", "anchor_pmids_restricted"]
POOL_COLUMNS = ["query_id", "pmid"]


def _write_csv(path: Path, columns: list[str], rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
    return path


def _database(path: Path, pmids: tuple[str, ...]) -> Path:
    connection = sqlite3.connect(path)
    try:
        connection.execute("CREATE TABLE docs (pmid TEXT PRIMARY KEY)")
        connection.execute("CREATE VIRTUAL TABLE docs_fts USING fts5(pmid UNINDEXED, title)")
        for pmid in pmids:
            connection.execute("INSERT INTO docs(pmid) VALUES (?)", (pmid,))
            connection.execute("INSERT INTO docs_fts(pmid, title) VALUES (?, ?)", (pmid, "title"))
        connection.commit()
    finally:
        connection.close()
    return path


class TestValidateE0Corpus(unittest.TestCase):
    def _inputs(self, root: Path, pmids: tuple[str, ...] = ("10001", "10002")):
        db = _database(root / "index.sqlite", pmids)
        queries = _write_csv(
            root / "queries.csv",
            QUERY_COLUMNS,
            [
                {
                    "query_id": "Q1",
                    "eligibility_status": "eligible",
                    "anchor_pmids_restricted": "10001 10002",
                }
            ],
        )
        pool = _write_csv(
            root / "pool.csv",
            POOL_COLUMNS,
            [{"query_id": "Q1", "pmid": "10001"}, {"query_id": "Q1", "pmid": "10002"}],
        )
        return db, queries, pool

    def test_all_anchors_present_in_docs_and_fts(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db, queries, pool = self._inputs(Path(directory))
            report = validate_e0_corpus(db, queries, pool)
            self.assertTrue(report["ok"], report)
            self.assertEqual(report["unique_anchor_pmid_count"], 2)
            self.assertEqual(report["docs_present_count"], 2)
            self.assertEqual(report["fts_present_count"], 2)
            self.assertFalse(report["metadata_checksums_verified"])

    def test_missing_anchor_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db, queries, pool = self._inputs(Path(directory), pmids=("10001",))
            report = validate_e0_corpus(db, queries, pool)
            self.assertFalse(report["ok"])
            self.assertEqual(report["missing_from_docs"], ["10002"])
            self.assertEqual(report["missing_from_fts"], ["10002"])

    def test_missing_fts_row_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = _database(root / "index.sqlite", ("10001",))
            connection = sqlite3.connect(db)
            try:
                connection.execute("DELETE FROM docs_fts WHERE pmid='10001'")
                connection.commit()
            finally:
                connection.close()
            queries = _write_csv(
                root / "queries.csv", QUERY_COLUMNS,
                [{"query_id": "Q1", "eligibility_status": "eligible",
                  "anchor_pmids_restricted": "10001"}],
            )
            pool = _write_csv(
                root / "pool.csv", POOL_COLUMNS,
                [{"query_id": "Q1", "pmid": "10001"}],
            )
            report = validate_e0_corpus(db, queries, pool)
            self.assertFalse(report["ok"])
            self.assertEqual(report["missing_from_fts"], ["10001"])

    def test_candidate_pool_must_match_restricted_anchors(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db, queries, pool = self._inputs(Path(directory))
            _write_csv(
                pool, POOL_COLUMNS,
                [{"query_id": "Q1", "pmid": "10001"}],
            )
            with self.assertRaisesRegex(ValueError, "does not exactly match"):
                validate_e0_corpus(db, queries, pool)

    def test_duplicate_pool_pairs_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db, queries, pool = self._inputs(Path(directory))
            _write_csv(
                pool, POOL_COLUMNS,
                [{"query_id": "Q1", "pmid": "10001"},
                 {"query_id": "Q1", "pmid": "10001"},
                 {"query_id": "Q1", "pmid": "10002"}],
            )
            with self.assertRaisesRegex(ValueError, "duplicate candidate-pool pair"):
                validate_e0_corpus(db, queries, pool)


if __name__ == "__main__":
    unittest.main()

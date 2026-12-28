"""Pin the journal schema dialect so a merge cannot collide two v2 schemas.

``ingest_journal.JOURNAL_SCHEMA_VERSION = 2`` names the dialect used by main:
``ingest_files`` carries ``records_rejected``. The hardening branch (PR #26)
ships a different dialect that also claims version 2 with
``records_rejected_invalid``. If a merge lands that column under the same
version number, this test fails and forces the version bump to 3 plus a
migration, exactly as documented at the constant.
"""
import sqlite3
import unittest

from spark import ingest_journal


class JournalDialectLockTests(unittest.TestCase):
    def test_fresh_journal_matches_version_2_dialect(self) -> None:
        connection = sqlite3.connect(":memory:")
        try:
            ingest_journal.initialize_journal(connection)
            columns = {
                row[1] for row in connection.execute("PRAGMA table_info(ingest_files)")
            }
            version = connection.execute("PRAGMA user_version").fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(version, 2)
        self.assertIn("records_rejected", columns)
        self.assertNotIn("records_rejected_invalid", columns)


if __name__ == "__main__":
    unittest.main()

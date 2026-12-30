"""Concurrency and exclusion tests for the Schema v3 migration lock (P1).

The migration stages a copy of the active snapshot, replaces it atomically and
deletes WAL sidecars, so it must never run while a coordinated writer, rollback
or second migration holds the store. These tests pin the exclusion contract on
both targets: snapshot stores (``ingest.lock``) and standalone databases
(sibling ``.<name>.v3-migrate.lock``).
"""
from __future__ import annotations

import fcntl
import shutil
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

try:  # package import (pytest prepend mode: repo root on sys.path)
    from tests.test_schema_v3 import UPDATE_XML, _make_baseline_xml, _write_gz
except ImportError:  # unittest discover (tests/ itself on sys.path)
    from test_schema_v3 import UPDATE_XML, _make_baseline_xml, _write_gz

from spark import provenance, schema_v3, snapshot_manager, update_coordinator
from spark.update_coordinator import resolve_database


class TestSchemaV3MigrationLocking(unittest.TestCase):
    def _make_store(self, root: Path, docs: int = 40) -> snapshot_manager.SnapshotStore:
        base = _write_gz(root / "pubmed27n0001.xml.gz", _make_baseline_xml(docs))
        upd = _write_gz(root / "pubmed27n1400.xml.gz", UPDATE_XML)
        store = snapshot_manager.SnapshotStore(root / "snaps")
        update_coordinator.run_ingestion(
            store, [base], update_starts={"27": 1400}, verify_md5=False
        )
        del upd
        return store

    def test_migration_honors_store_lock_and_times_out(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = self._make_store(root)
            db = store.active_path()
            assert db is not None
            with store.locked():  # simulate an in-flight coordinated writer
                with self.assertRaises(TimeoutError) as caught:
                    schema_v3.migrate_to_v3(store.root, lock_timeout=0.2)
                self.assertIn("ingest.lock", str(caught.exception))
                # The active generation is untouched and still v2.
                conn = sqlite3.connect(db)
                try:
                    self.assertFalse(provenance.is_schema_v3(conn))
                finally:
                    conn.close()
            # Lock released: the same call now succeeds and the database
            # becomes Schema v3.
            report = schema_v3.migrate_to_v3(store.root)
            self.assertTrue(report["ok"])
            self.assertFalse(report["already_v3"])

    def test_concurrent_migrations_serialize_on_store_lock(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = self._make_store(root)
            results: list[object] = []
            barrier = threading.Barrier(3)

            def worker() -> None:
                barrier.wait()
                try:
                    results.append(
                        schema_v3.migrate_to_v3(store.root, lock_timeout=30.0)
                    )
                except Exception as exc:  # noqa: BLE001 - recorded as failure
                    results.append(exc)

            threads = [threading.Thread(target=worker) for _ in range(3)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            self.assertEqual(len(results), 3)
            reports = [r for r in results if isinstance(r, dict)]
            self.assertEqual(len(reports), 3)
            self.assertTrue(all(r["ok"] for r in reports))
            # Exactly one migration performs the rewrite; the others observe
            # the already-v3 state left by the winner.
            self.assertEqual(sum(1 for r in reports if not r["already_v3"]), 1)
            db = store.active_path()
            assert db is not None
            conn = sqlite3.connect(db)
            try:
                self.assertTrue(provenance.is_schema_v3(conn))
            finally:
                conn.close()

    def test_standalone_migration_honors_sibling_lock_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = self._make_store(root)
            plain = root / "plain" / "standalone.db"
            plain.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(store.active_path(), plain)
            lock_path = plain.parent / ".standalone.db.v3-migrate.lock"
            self.assertIsNone(resolve_database(plain))
            handle = lock_path.open("a+")
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                with self.assertRaises(TimeoutError) as caught:
                    schema_v3.migrate_to_v3(plain, lock_timeout=0.2)
                self.assertIn(".standalone.db.v3-migrate.lock", str(caught.exception))
            finally:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                handle.close()
            report = schema_v3.migrate_to_v3(plain)
            self.assertTrue(report["ok"])
            self.assertFalse(report["already_v3"])
            conn = sqlite3.connect(plain)
            try:
                self.assertTrue(provenance.is_schema_v3(conn))
            finally:
                conn.close()

    def test_store_lock_timeout_message_names_the_lock_path(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = self._make_store(root)
            with store.locked():
                try:
                    schema_v3.migrate_to_v3(store.root, lock_timeout=0.05)
                except TimeoutError as exc:
                    self.assertIn(str(store.lock_path), str(exc))
                else:
                    self.fail("TimeoutError expected while the store is locked")

    def test_missing_database_is_rejected_before_locking(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaises(ValueError):
                schema_v3.migrate_to_v3(root / "does-not-exist.db")

    def test_migration_refuses_to_run_without_exclusion_support(self) -> None:
        """Without fcntl the migration must refuse, never run unprotected."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            store = self._make_store(root)
            original = schema_v3.fcntl
            schema_v3.fcntl = None
            try:
                with self.assertRaises(RuntimeError) as caught:
                    schema_v3.migrate_to_v3(store.root)
                self.assertIn(
                    "refuses to run without an exclusive advisory lock",
                    str(caught.exception),
                )
                # No staging litter, active database still v2.
                staging = list((root / "snaps").glob(".*v3-migrating*"))
                self.assertEqual(staging, [])
                conn = sqlite3.connect(store.active_path())
                try:
                    self.assertFalse(provenance.is_schema_v3(conn))
                finally:
                    conn.close()
            finally:
                schema_v3.fcntl = original


if __name__ == "__main__":
    unittest.main()

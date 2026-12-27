"""Tests for snapshot-store hardening: rollback locking, history, cleanup safety.

These encode the corrected snapshot findings from the verified audit: the
active generation is activated before cleanup (so the original P0 scenario
cannot happen), but rollback ran without the store lock, picked the newest
non-active generation (oscillating instead of walking backwards), and the
cleanup could target the generation the pointer names after a rollback.
"""
from __future__ import annotations

import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path

try:  # POSIX process-wide exclusion; the lock tests need real flock semantics
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None

from spark.integrity import CheckResult, ValidationReport
from spark.snapshot_manager import SNAPSHOT_FILENAME, SnapshotStore

_OK_REPORT = ValidationReport((CheckResult("stub", True, "stub report"),))


class SnapshotHardeningTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)

    def make_store(self, retain: int = 2) -> SnapshotStore:
        return SnapshotStore(self.root / f"store-{retain}", retain=retain)

    def promote_generation(self, store: SnapshotStore) -> str:
        store.prepare_staging("fresh")
        connection = sqlite3.connect(store.staging_database())
        connection.executescript(
            """
            CREATE TABLE IF NOT EXISTS docs (pmid TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS docs_fts (pmid TEXT);
            """
        )
        connection.close()
        return store.promote(_OK_REPORT)

    @staticmethod
    def generations_on_disk(store: SnapshotStore) -> list[str]:
        return sorted(
            path.name.split("-", 1)[1]
            for path in store.snapshots_dir.glob("gen-*")
        )


class TestRollbackSemantics(SnapshotHardeningTestBase):
    def test_repeated_rollback_walks_back_without_oscillating(self) -> None:
        store = self.make_store(retain=3)
        for _ in range(3):
            self.promote_generation(store)
        self.assertEqual(store.active_generation(), "000003")
        self.assertEqual(store.rollback(), "000002")
        self.assertEqual(store.rollback(), "000001")
        with self.assertRaisesRegex(RuntimeError, "no retained generation.*retired"):
            store.rollback()
        self.assertEqual(store.active_generation(), "000001")

    def test_promotion_after_rollback_never_reactivates_a_retired_generation(
        self,
    ) -> None:
        store = self.make_store(retain=3)
        for _ in range(3):
            self.promote_generation(store)
        self.assertEqual(store.rollback(), "000002")
        self.promote_generation(store)  # gen-000004 over the retired gen-000003
        self.assertEqual(store.rollback(), "000002")

    def test_rollback_records_history_with_the_abandoned_generation(self) -> None:
        store = self.make_store(retain=2)
        self.promote_generation(store)
        self.promote_generation(store)
        self.assertEqual(store.rollback(), "000001")
        entries = store.activation_history()
        self.assertEqual(
            [entry["operation"] for entry in entries],
            ["promote", "promote", "rollback"],
        )
        self.assertEqual(entries[-1]["generation"], "000001")
        self.assertEqual(entries[-1]["previous"], "000002")

    def test_corrupt_activation_history_fails_closed(self) -> None:
        store = self.make_store(retain=2)
        self.promote_generation(store)
        self.promote_generation(store)
        with store.history_path.open("a", encoding="utf-8") as stream:
            stream.write("{truncated\n")
        with self.assertRaisesRegex(RuntimeError, "corrupt activation history"):
            store.rollback()


class TestCleanupSafety(SnapshotHardeningTestBase):
    def test_collect_generations_never_deletes_the_active_generation(self) -> None:
        """Post-rollback layout: the pointer names an old, kept generation."""
        store = self.make_store(retain=2)
        for number in (1, 2, 3):
            generation_dir = store.generation_dir(f"{number:06d}")
            generation_dir.mkdir(parents=True)
            (generation_dir / SNAPSHOT_FILENAME).touch()
        store.pointer_path.write_text("000001\n", encoding="utf-8")
        store._collect_generations()
        self.assertEqual(self.generations_on_disk(store), ["000001", "000003"])
        self.assertEqual(store.active_generation(), "000001")

    def test_promotion_cleanup_keeps_retained_generations_and_valid_pointer(
        self,
    ) -> None:
        store = self.make_store(retain=2)
        for _ in range(4):
            self.promote_generation(store)
        self.assertEqual(self.generations_on_disk(store), ["000003", "000004"])
        self.assertEqual(store.active_generation(), "000004")


@unittest.skipIf(fcntl is None, "flock unavailable on this platform")
class TestRollbackLocking(SnapshotHardeningTestBase):
    def test_rollback_waits_while_the_promotion_lock_is_held(self) -> None:
        store = self.make_store(retain=2)
        self.promote_generation(store)
        self.promote_generation(store)
        outcome: dict[str, object] = {}
        finished = threading.Event()
        started = threading.Event()

        def worker() -> None:
            started.set()
            try:
                outcome["generation"] = store.rollback()
            except Exception as exc:  # pragma: no cover - surfaced below
                outcome["error"] = exc
            finally:
                finished.set()

        with store.locked():
            thread = threading.Thread(target=worker)
            thread.start()
            self.assertTrue(started.wait(timeout=5))
            self.assertFalse(
                finished.wait(timeout=0.5),
                "rollback completed while the promotion lock was still held",
            )
        self.assertTrue(finished.wait(timeout=5), "rollback never completed")
        thread.join(timeout=5)
        self.assertNotIn("error", outcome)
        self.assertEqual(outcome.get("generation"), "000001")
        self.assertEqual(store.active_generation(), "000001")


if __name__ == "__main__":
    unittest.main()

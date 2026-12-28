"""Audit-v3 phase-1 hardening re-implemented on the recovered main line.

G-060's usable-events guard already landed on main (commit 05a39a3) with the
all-empty contract in tests/test_audit_fixes.py; this module adds the parity
regression test and protects the absent-deletes contract. The hardening items
that never reached any remote branch are restored here: rejected_invalid
accounting (G-061 — the counters live on the result objects; the journal
COLUMN half of G-061 was superseded by the NEW-3 resolution, which keeps the
v2 dialect lock with ``records_rejected`` and requires PR #26 to bump the
version on merge, see ingest_journal.JOURNAL_SCHEMA_VERSION) and the
coordinator-default CLI ingest (G-062).
"""
from __future__ import annotations

import gzip
import hashlib
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest import mock

from spark import snapshot_manager, update_coordinator
from spark.ingest import ingest_file
from spark.ingest_journal import JOURNAL_SCHEMA_VERSION, initialize_journal
from spark.integrity import validate_snapshot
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
            # v2 dialect (NEW-3 resolution): rejections journal under
            # records_rejected; the invalid breakdown lives on the counters.
            row = connection.execute(
                "SELECT records_upserted, records_rejected "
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
    """G-061 half kept under the v2 dialect lock: v1 journals gain the
    ``records_rejected`` column in place (the NEW-3 resolution keeps v2 on the
    main dialect; the hardening branch's column requires a version bump)."""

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
            self.assertIn("records_rejected", columns)
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            self.assertEqual(version, JOURNAL_SCHEMA_VERSION)
            preserved = connection.execute(
                "SELECT filename, records_upserted, records_rejected "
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


class TestRollbackHardening(HardeningTestBase):
    """G-065: bounded lock acquisition and a validated rollback target."""

    def _two_generations(self) -> None:
        run_ingestion(
            self.store,
            [self._source(
                "pubmed25n0001.xml.gz",
                _xml(
                    _article("111", "Heart failure treatment", "Patients received therapy."),
                    _article("222", "Oncology screening", "Tumor markers were measured."),
                ),
            )],
        )
        run_ingestion(
            self.store,
            [self._source(
                "pubmed25in0001.xml.gz",
                _xml(
                    _article("333", "Immunotherapy cohort", "Checkpoint inhibitors studied."),
                    deletes=("222",),
                ),
            )],
        )

    def test_rollback_refuses_corrupt_target_generation(self) -> None:
        self._two_generations()
        target_db = self.store.snapshots_dir / "gen-000001" / "spark.sqlite3"
        # file-level corruption, as a crash-truncated generation would look
        target_db.write_bytes(b"this is not a SQLite database file")
        with self.assertRaises(RuntimeError) as context:
            self.store.rollback()
        self.assertIn("rollback refused", str(context.exception))
        self.assertIn("integrity", str(context.exception))
        # the pointer never moved: the broken generation was not activated
        self.assertEqual(self.store.active_generation(), "000002")

    def test_rollback_lock_acquisition_times_out(self) -> None:
        self._two_generations()
        contender = SnapshotStore(self.store.root)
        with self.store.locked():
            with mock.patch.object(
                snapshot_manager, "ROLLBACK_LOCK_TIMEOUT_SECONDS", 0.1
            ):
                with self.assertRaises(TimeoutError):
                    contender.rollback()
        # after releasing the lock the rollback proceeds normally
        self.assertEqual(contender.rollback(), "000001")


class TestSeededHashSample(HardeningTestBase):
    """G-075: the integrity hash sample is seeded, reproducible and logged."""

    def _populated_database(self) -> Path:
        articles = tuple(
            _article(str(1000 + index), f"Study {index}", f"Abstract body {index}.")
            for index in range(60)
        )
        run_ingestion(
            self.store, [self._source("pubmed25n0001.xml.gz", _xml(*articles))]
        )
        return self.store.active_path()

    def test_same_seed_reproduces_the_same_sample(self) -> None:
        database = self._populated_database()
        first = validate_snapshot(database, hash_sample_size=5)
        second = validate_snapshot(database, hash_sample_size=5)
        detail = lambda report: dict(  # noqa: E731
            (check.name, check.detail) for check in report.checks
        )["record_hash_sample"]
        self.assertEqual(detail(first), detail(second))
        self.assertIn("seed=0", detail(first))
        self.assertIn(":", detail(first))

    def test_different_seed_rotates_verified_pmids(self) -> None:
        database = self._populated_database()
        detail = lambda report, **kwargs: dict(  # noqa: E731
            (check.name, check.detail) for check in report.checks
        )["record_hash_sample"]
        zero = detail(validate_snapshot(database, hash_sample_size=5, seed=0))
        one = detail(validate_snapshot(database, hash_sample_size=5, seed=1))
        self.assertNotEqual(zero, one)

    def test_tampered_sampled_record_fails_the_gate(self) -> None:
        database = self._populated_database()
        report = validate_snapshot(database, hash_sample_size=5)
        detail = dict((check.name, check.detail) for check in report.checks)[
            "record_hash_sample"
        ]
        pmid = detail.rsplit(": ", 1)[1].split(",")[0]
        connection = sqlite3.connect(database)
        try:
            connection.execute(
                "UPDATE docs SET content_sha256='tampered' WHERE pmid=?", (pmid,)
            )
            connection.commit()
        finally:
            connection.close()
        broken = validate_snapshot(database, hash_sample_size=5)
        self.assertFalse(broken.ok)
        hash_check = dict((check.name, check.detail) for check in broken.checks)[
            "record_hash_sample"
        ]
        self.assertIn(pmid, hash_check)
        self.assertIn("does not match", hash_check)


class TestTombstoneContract(HardeningTestBase):
    """G-083: the deliberate tombstone divergence between the two paths
    (silent skip vs hard abort), as documented in docs/adr/ADR-0001."""

    def _tombstoned_store(self) -> None:
        run_ingestion(
            self.store,
            [self._source(
                "pubmed25n0001.xml.gz",
                _xml(_article("111", "Baseline record", "Usable abstract.")),
            )],
        )
        run_ingestion(
            self.store,
            [self._source("pubmed25in0001.xml.gz", _xml(deletes=("111",)))],
        )

    def test_reimport_divergence_is_deliberate_and_reinstatement_matches(self) -> None:
        self._tombstoned_store()
        reimport = self._source(
            "pubmed25in0002.xml.gz",
            _xml(_article("111", "Resurrected record", "Usable abstract.")),
        )
        # legacy: the tombstone lives in the legacy database itself, so the
        # skip is exercised by replaying baseline -> delete -> reimport there
        legacy_db = self.root / "legacy.sqlite3"
        baseline = self._source(
            "pubmed25n0001.xml.gz",
            _xml(_article("111", "Baseline record", "Usable abstract.")),
        )
        deletion = self._source("pubmed25in0001.xml.gz", _xml(deletes=("111",)))
        ingest_file(baseline, legacy_db)
        ingest_file(deletion, legacy_db)
        counters = ingest_file(reimport, legacy_db)
        self.assertEqual(counters["skipped_deleted"], 1)
        self.assertEqual(counters["imported"], 0)
        # coordinator: hard abort without explicit permission
        with self.assertRaises(IngestAbortedError) as context:
            run_ingestion(self.store, [reimport])
        self.assertIn("tombstoned", str(context.exception))
        # both paths reinstate under the explicit flag
        reinstated = run_ingestion(self.store, [reimport], allow_reinstate=True)
        self.assertTrue(reinstated.promoted)
        self.assertIn("111", _docs(self.store.active_path()))
        legacy_counters = ingest_file(
            reimport, self.root / "legacy2.sqlite3", allow_reinstate=True
        )
        self.assertEqual(legacy_counters["imported"], 1)


class TestBackupApiStaging(HardeningTestBase):
    """G-076 / AC-3.2: the incremental staging seed goes through the
    SQLite Backup API with observable page progress."""

    def _two_generation_store(self) -> None:
        run_ingestion(
            self.store,
            [self._source(
                "pubmed25n0001.xml.gz",
                _xml(
                    _article("111", "Heart failure treatment", "Patients received therapy."),
                    _article("222", "Oncology screening", "Tumor markers were measured."),
                ),
            )],
        )
        run_ingestion(
            self.store,
            [self._source(
                "pubmed25in0001.xml.gz",
                _xml(_article("333", "Immunotherapy cohort", "Checkpoint inhibitors studied.")),
            )],
        )

    def test_incremental_staging_seeds_full_content(self) -> None:
        self._two_generation_store()
        staged = self.store.prepare_staging("incremental")
        active = self.store.active_path()
        connection = sqlite3.connect(f"file:{staged}?mode=ro", uri=True)
        try:
            staged_pmids = {
                row[0] for row in connection.execute("SELECT pmid FROM docs")
            }
        finally:
            connection.close()
        active_connection = sqlite3.connect(f"file:{active}?mode=ro", uri=True)
        try:
            active_pmids = {
                row[0] for row in active_connection.execute("SELECT pmid FROM docs")
            }
        finally:
            active_connection.close()
        self.assertEqual(staged_pmids, active_pmids)
        self.assertTrue(validate_snapshot(staged).ok)

    def test_staging_progress_callback_reports_totals(self) -> None:
        self._two_generation_store()
        observed: list[tuple[int, int]] = []
        self.store.prepare_staging(
            "incremental", progress=lambda copied, total: observed.append((copied, total))
        )
        self.assertGreater(len(observed), 0)
        last_copied, last_total = observed[-1]
        self.assertEqual(last_copied, last_total)
        self.assertGreater(last_total, 0)

    def test_fresh_mode_still_creates_empty_slot(self) -> None:
        self._two_generation_store()
        staged = self.store.prepare_staging("fresh")
        self.assertTrue(staged.exists())
        self.assertEqual(staged.stat().st_size, 0)


class TestDigestBoundToParsedBytes(HardeningTestBase):
    """G-066: the journaled sha256 names the exact bytes the parser read."""

    def test_file_swapped_after_verification_is_rejected(self) -> None:
        baseline = self._source(
            "pubmed25n0001.xml.gz",
            _xml(_article("111", "Honest record", "Usable abstract.")),
        )
        poisoned = gzip.compress(
            _xml(_article("666", "Poisoned record", "Swapped after verification."))
        )

        def swap_inside_the_verify_window(source):
            # simulates the TOCTOU window: identity "passed", then the file
            # on disk is replaced before the parser opens it
            Path(source.path).write_bytes(poisoned)

        with mock.patch.object(
            update_coordinator, "_verify_source_identity", swap_inside_the_verify_window
        ):
            with self.assertRaises(IngestAbortedError) as context:
                run_ingestion(self.store, [baseline])
        self.assertIn("digest drift", str(context.exception))
        # nothing was promoted and nothing landed in the snapshot
        self.assertIsNone(self.store.active_generation())
        self.assertEqual(self.store.quarantine_dir.exists() and
                         any(self.store.quarantine_dir.iterdir()), True)

    def test_journaled_digest_names_parsed_bytes(self) -> None:
        baseline = self._source(
            "pubmed25n0001.xml.gz",
            _xml(_article("111", "Honest record", "Usable abstract.")),
        )
        run_ingestion(self.store, [baseline])
        on_disk = hashlib.sha256(baseline.read_bytes()).hexdigest()
        connection = sqlite3.connect(f"file:{self.store.active_path()}?mode=ro", uri=True)
        try:
            row = connection.execute(
                "SELECT sha256, size_bytes FROM ingest_files WHERE status='applied'"
            ).fetchone()
        finally:
            connection.close()
        self.assertEqual(row, (on_disk, baseline.stat().st_size))


CRASH_CHILD_TEMPLATE = textwrap.dedent(
    """
    import os
    import signal
    import sys
    from pathlib import Path

    from spark import snapshot_manager
    from spark.snapshot_manager import SnapshotStore
    from spark.update_coordinator import run_ingestion

    store_root, xml_path, window = sys.argv[1], sys.argv[2], sys.argv[3]

    if window == "after_rename":
        def die(self, generation, *, operation):
            os.kill(os.getpid(), signal.SIGKILL)

        snapshot_manager.SnapshotStore._activate = die
    elif window == "before_promotion":
        def die(self, report):
            os.kill(os.getpid(), signal.SIGKILL)

        snapshot_manager.SnapshotStore.promote = die

    result = run_ingestion(SnapshotStore(store_root), [Path(xml_path)])
    print(f"completed {result.generation}")
    """
)


class TestPromoteCrashWindows(HardeningTestBase):
    """G-071: real SIGKILL at the promotion discontinuities, then resume.

    A crash between the staging rename and the pointer write leaves an
    orphaned generation on disk; a crash before promotion leaves a staging
    slot. Both windows must keep the active snapshot intact and the next
    run must recover without operator intervention.
    """

    def _crash_child(self, window: str, xml_path: Path) -> int:
        script = self.root / "crash_child.py"
        script.write_text(CRASH_CHILD_TEMPLATE, encoding="utf-8")
        finished = subprocess.run(
            [sys.executable, str(script), str(self.store.root), str(xml_path), window],
            cwd=REPO,
            capture_output=True,
            text=True,
        )
        return finished.returncode

    def _baseline(self) -> Path:
        return self._source(
            "pubmed25n0001.xml.gz",
            _xml(
                _article("111", "Heart failure treatment", "Patients received therapy."),
                _article("222", "Oncology screening", "Tumor markers were measured."),
            ),
        )

    def _update(self) -> Path:
        return self._source(
            "pubmed25in0001.xml.gz",
            _xml(
                _article("333", "Immunotherapy cohort", "Checkpoint inhibitors studied."),
                deletes=("222",),
            ),
        )

    def test_sigkill_between_rename_and_pointer_write_recovers(self) -> None:
        run_ingestion(self.store, [self._baseline()])
        update = self._update()
        self.assertEqual(self._crash_child("after_rename", update), -9)
        # the pointer never moved: the baseline snapshot is still active
        self.assertEqual(self.store.active_generation(), "000001")
        self.assertIn("111", _docs(self.store.active_path()))
        # the renamed generation is orphaned on disk without a pointer
        self.assertTrue((self.store.snapshots_dir / "gen-000002").is_dir())
        # resume: the next run seeds from the still-active baseline and promotes
        result = run_ingestion(self.store, [update])
        self.assertTrue(result.promoted)
        self.assertEqual(self.store.active_generation(), "000003")
        self.assertEqual(_docs(self.store.active_path()), {"111", "333"})

    def test_sigkill_before_promotion_recovers(self) -> None:
        run_ingestion(self.store, [self._baseline()])
        update = self._update()
        self.assertEqual(self._crash_child("before_promotion", update), -9)
        self.assertEqual(self.store.active_generation(), "000001")
        # the staging slot was already seeded when the process died
        self.assertTrue(self.store.staging_dir.exists())
        self.assertFalse((self.store.snapshots_dir / "gen-000002").exists())
        # resume: prepare_staging discards the leftover slot and promotes cleanly
        result = run_ingestion(self.store, [update])
        self.assertTrue(result.promoted)
        self.assertEqual(self.store.active_generation(), "000002")
        self.assertEqual(_docs(self.store.active_path()), {"111", "333"})


class TestWalConcurrencyProfile(HardeningTestBase):
    """G-049 (partial): the journal profile is WAL — read-only consumers see
    committed state during an open write transaction, and a clean close
    leaves a single database file per promoted generation."""

    def test_promoted_generation_is_wal_and_sidecar_free(self) -> None:
        run_ingestion(self.store, [self._source(
            "pubmed25n0001.xml.gz",
            _xml(_article("111", "Heart failure treatment", "Patients received therapy.")),
        )])
        db = self.store.active_path()
        # the run's read-write validation close checkpoints WAL away
        self.assertFalse((db.parent / "spark.sqlite3-wal").exists())
        self.assertFalse((db.parent / "spark.sqlite3-shm").exists())
        reader = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            self.assertEqual(reader.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            self.assertEqual(reader.execute("SELECT COUNT(*) FROM docs").fetchone()[0], 1)
        finally:
            reader.close()
        # a read-only reader may leave sidecars behind it cannot clean
        # (a 0-byte wal plus shm); they carry no data — the main file stays
        # self-sufficient for copies, and the next writer's close removes them
        wal = db.parent / "spark.sqlite3-wal"
        if wal.exists():
            self.assertEqual(wal.stat().st_size, 0)

    def test_incremental_seed_from_wal_source_stays_readable(self) -> None:
        run_ingestion(self.store, [self._source(
            "pubmed25n0001.xml.gz",
            _xml(_article("111", "Heart failure treatment", "Patients received therapy.")),
        )])
        result = run_ingestion(self.store, [self._source(
            "pubmed25in0001.xml.gz",
            _xml(_article("333", "Immunotherapy cohort", "Checkpoint inhibitors studied.")),
        )])
        self.assertTrue(result.promoted)
        db = self.store.active_path()
        self.assertFalse((db.parent / "spark.sqlite3-wal").exists())
        reader = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            self.assertEqual(reader.execute("SELECT COUNT(*) FROM docs").fetchone()[0], 2)
        finally:
            reader.close()

    def test_reader_sees_committed_state_during_open_write(self) -> None:
        run_ingestion(self.store, [self._source(
            "pubmed25n0001.xml.gz",
            _xml(_article("111", "Heart failure treatment", "Patients received therapy.")),
        )])
        db = self.store.active_path()
        scratch = self.root / "wal-write-probe.sqlite3"
        source_conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        target_conn = sqlite3.connect(scratch)
        source_conn.backup(target_conn)
        target_conn.close()
        source_conn.close()
        writer = sqlite3.connect(scratch)
        writer.execute(
            "INSERT INTO docs VALUES ('999', 't', 'a', '', '', '[]', 'x')"
        )
        reader = sqlite3.connect(f"file:{scratch}?mode=ro", uri=True)
        try:
            self.assertEqual(
                reader.execute("SELECT COUNT(*) FROM docs").fetchone()[0], 1
            )
        finally:
            reader.close()
        writer.rollback()
        writer.close()



if __name__ == "__main__":
    unittest.main()

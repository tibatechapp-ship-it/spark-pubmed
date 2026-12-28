"""Failure-matrix tests for the ordered PubMed update coordinator.

Each test corresponds to a row of the ingestion integrity contract: an
old, duplicate, corrupt or interrupted feed must never replace a good
snapshot with an incomplete one.
"""
from __future__ import annotations

import gzip
import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from spark import ingest_journal, source_manifest, update_coordinator
from spark.integrity import validate_snapshot
from spark.provenance import source_history
from spark.snapshot_manager import SnapshotStore
from spark.source_manifest import (
    SourceFile,
    build_source_manifest,
    parse_pubmed_filename,
)
from spark.update_coordinator import IngestAbortedError, iter_pubmed_events, run_ingestion


def _article(pmid: str, title: str, abstract: str) -> str:
    return f"""  <PubmedArticle>
    <MedlineCitation>
      <PMID>{pmid}</PMID>
      <Article>
        <ArticleTitle>{title}</ArticleTitle>
        <Abstract><AbstractText>{abstract}</AbstractText></Abstract>
      </Article>
    </MedlineCitation>
    <PubmedData>
      <ArticleIdList><ArticleId IdType="doi">10.1/{pmid}</ArticleId></ArticleIdList>
    </PubmedData>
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


BASELINE_XML = _xml(
    _article("111", "Heart failure treatment", "Patients received therapy."),
    _article("222", "Oncology screening", "Tumor markers were measured."),
)
UPDATE1_XML = _xml(
    _article("111", "Heart failure revised therapy", "Updated protocol applied."),
    _article("333", "Immunotherapy cohort", "Checkpoint inhibitors studied."),
    deletes=("222",),
)
UPDATE2_XML = _xml(deletes=("999",))
REINSTATE_XML = _xml(_article("222", "Oncology screening restored", "Record reinstated."))


def _write_gz(path: Path, data: bytes) -> Path:
    with gzip.open(path, "wb") as stream:
        stream.write(data)
    return path


def _docs(database: Path) -> dict[str, str]:
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
        return dict(connection.execute("SELECT pmid, title FROM docs").fetchall())
    finally:
        connection.close()


def _fts_pmids(database: Path) -> set[str]:
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
        return {row[0] for row in connection.execute("SELECT pmid FROM docs_fts")}
    finally:
        connection.close()


def _applied_rows(database: Path) -> list[tuple[str, str]]:
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
        return connection.execute(
            "SELECT filename, status FROM ingest_files WHERE status='applied' ORDER BY id"
        ).fetchall()
    except sqlite3.OperationalError:
        return []
    finally:
        connection.close()


class CoordinatorTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)
        self.store = SnapshotStore(self.root / "store")

    def _source(self, name: str, data: bytes) -> Path:
        return _write_gz(self.root / name, data)


class TestOrderedIngestion(CoordinatorTestBase):
    def test_fresh_baseline_promotes_generation(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        result = run_ingestion(self.store, [baseline])
        self.assertTrue(result.promoted)
        self.assertEqual(result.generation, "000001")
        self.assertEqual(result.mode, "fresh")
        self.assertEqual(result.docs_count, 2)
        self.assertEqual(result.records["new"], 2)
        self.assertTrue(result.validation.ok)
        self.assertEqual(set(_docs(self.store.active_path())), {"111", "222"})
        self.assertEqual(_fts_pmids(self.store.active_path()), {"111", "222"})

    def test_empty_only_pubmed_file_cannot_promote(self) -> None:
        empty = _xml(_article("444", "", ""))

        fresh = self._source("pubmed25n0001.xml.gz", empty)
        with self.assertRaises(IngestAbortedError) as fresh_error:
            run_ingestion(self.store, [fresh])
        self.assertIn("no usable PubMed records", str(fresh_error.exception))
        self.assertIsNone(self.store.active_generation())

        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        empty_update = self._source("pubmed25in0001.xml.gz", empty)
        with self.assertRaises(IngestAbortedError) as update_error:
            run_ingestion(self.store, [empty_update])
        self.assertIn("no usable PubMed records", str(update_error.exception))
        self.assertEqual(self.store.active_generation(), "000001")
        self.assertEqual(set(_docs(self.store.active_path())), {"111", "222"})

    def test_update_applies_add_revise_delete(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        update = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)
        run_ingestion(self.store, [baseline])
        result = run_ingestion(self.store, [update])
        self.assertEqual(result.mode, "incremental")
        self.assertEqual(result.records, {
            "upserted": 2, "new": 1, "revised": 1, "deleted": 1, "skipped_empty": 0,
            "rejected": 0, "rejected_invalid": 0,
        })
        self.assertEqual(result.generation, "000002")
        docs = _docs(self.store.active_path())
        self.assertEqual(set(docs), {"111", "333"})
        self.assertEqual(docs["111"], "Heart failure revised therapy")
        self.assertEqual(_fts_pmids(self.store.active_path()), {"111", "333"})

    def test_duplicate_file_is_ignored_and_documented(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        result = run_ingestion(self.store, [baseline])
        self.assertFalse(result.promoted)
        self.assertEqual(result.generation, "000001")
        self.assertEqual(result.docs_count, 2)
        self.assertEqual(result.decisions[0]["decision"], "skip_duplicate")
        self.assertEqual(len(_applied_rows(self.store.active_path())), 1)

    def test_replayed_file_with_modified_content_is_rejected_stale(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        tampered = self._source(
            "pubmed25n0001.xml.gz",
            _xml(_article("111", "Tampered title", "Rewritten history.")),
        )
        with self.assertRaises(IngestAbortedError) as context:
            run_ingestion(self.store, [tampered])
        self.assertIn("older than applied", str(context.exception))
        self.assertEqual(self.store.active_generation(), "000001")
        self.assertIn("111", _docs(self.store.active_path()))

    def test_missing_update_file_rejected_as_gap(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        update1 = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)
        run_ingestion(self.store, [baseline, update1])
        gap = self._source("pubmed25in0003.xml.gz", UPDATE2_XML)
        with self.assertRaises(IngestAbortedError) as context:
            run_ingestion(self.store, [gap])
        self.assertIn("missing update release 25 sequence 2", str(context.exception))
        self.assertEqual(self.store.active_generation(), "000001")
        self.assertFalse(self.store.staging_dir.exists())

    def test_corrupt_update_aborts_and_quarantines(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        corrupt = self.root / "pubmed25in0001.xml.gz"
        corrupt.write_bytes(gzip.compress(UPDATE1_XML)[:40])
        with self.assertRaises(IngestAbortedError) as context:
            run_ingestion(self.store, [corrupt])
        self.assertIn("quarantined", str(context.exception))
        quarantined = list(self.store.quarantine_dir.iterdir())
        self.assertEqual(len(quarantined), 2)
        self.assertEqual(self.store.active_generation(), "000001")
        self.assertIn("222", _docs(self.store.active_path()))
        self.assertFalse(self.store.staging_dir.exists())

    def test_interrupted_file_cannot_replace_state_then_resumes(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        update = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)
        run_ingestion(self.store, [baseline])

        original_iter = update_coordinator.iter_pubmed_events

        def crashing_factory(path: Path, *, stream=None):
            for index, event in enumerate(original_iter(path, stream=stream)):
                if index >= 1:
                    raise RuntimeError("simulated crash mid-file")
                yield event

        with mock.patch.object(update_coordinator, "iter_pubmed_events", crashing_factory):
            with self.assertRaises(IngestAbortedError) as context:
                run_ingestion(self.store, [update])
        self.assertIn("simulated crash", str(context.exception))
        self.assertEqual(self.store.active_generation(), "000001")
        self.assertIn("222", _docs(self.store.active_path()))

        result = run_ingestion(self.store, [update])
        self.assertTrue(result.promoted)
        docs = _docs(self.store.active_path())
        self.assertEqual(set(docs), {"111", "333"})
        self.assertEqual(
            [name for name, _ in _applied_rows(self.store.active_path())],
            ["pubmed25n0001.xml.gz", "pubmed25in0001.xml.gz"],
        )

    def test_delete_of_unknown_pmid_is_harmless(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        update1 = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)
        update2 = self._source("pubmed25in0002.xml.gz", UPDATE2_XML)
        run_ingestion(self.store, [baseline])
        run_ingestion(self.store, [update1])
        result = run_ingestion(self.store, [update2])
        self.assertEqual(result.records["deleted"], 0)
        self.assertEqual(set(_docs(self.store.active_path())), {"111", "333"})

    def test_rollback_restores_last_good_snapshot(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        update = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)
        run_ingestion(self.store, [baseline])
        run_ingestion(self.store, [update])
        self.assertEqual(self.store.rollback(), "000001")
        self.assertEqual(set(_docs(self.store.active_path())), {"111", "222"})

    def test_new_baseline_release_supersedes_old(self) -> None:
        baseline24 = self._source("pubmed24n0001.xml.gz", _xml(_article("777", "Old era", "Old.")))
        run_ingestion(self.store, [baseline24])
        baseline25 = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        stale_update24 = self._source(
            "pubmed24in0001.xml.gz", _xml(_article("888", "Stale era", "Stale."))
        )
        result = run_ingestion(self.store, [baseline25, stale_update24])
        self.assertEqual(result.mode, "fresh")
        decisions = {d["filename"]: d["decision"] for d in result.decisions}
        self.assertEqual(decisions["pubmed24in0001.xml.gz"], "superseded")
        self.assertEqual(set(_docs(self.store.active_path())), {"111", "222"})


class TestIntegrityGate(CoordinatorTestBase):
    def test_tampered_record_hash_fails_gate_and_blocks_promotion(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        tampered = self.root / "tampered.db"
        shutil.copyfile(self.store.active_path(), tampered)
        connection = sqlite3.connect(tampered)
        try:
            connection.execute(
                "UPDATE docs SET abstract='rewritten history' WHERE pmid='111'"
            )
            connection.commit()
        finally:
            connection.close()
        report = validate_snapshot(tampered, expected_docs=2)
        self.assertFalse(report.ok)
        self.assertIn("record_hash_sample", [check.name for check in report.failures])
        with self.assertRaisesRegex(RuntimeError, "promotion refused"):
            self.store.promote(report)

    def test_gate_detects_fts_orphans(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        broken = self.root / "broken.db"
        shutil.copyfile(self.store.active_path(), broken)
        connection = sqlite3.connect(broken)
        try:
            connection.execute("DELETE FROM docs_fts WHERE pmid='111'")
            connection.commit()
        finally:
            connection.close()
        report = validate_snapshot(broken, expected_docs=2)
        self.assertFalse(report.ok)
        self.assertIn("index_alignment", [check.name for check in report.failures])

    def test_gate_detects_fts_swap_that_preserves_row_counts(self) -> None:
        """A duplicated PMID replacing a missing one must not pass alignment."""
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        broken = self.root / "broken.db"
        shutil.copyfile(self.store.active_path(), broken)
        connection = sqlite3.connect(broken)
        try:
            connection.execute(
                "INSERT INTO docs_fts(pmid,title,abstract,mesh) VALUES('111','x','y','')"
            )
            connection.execute("DELETE FROM docs_fts WHERE pmid='222'")
            connection.commit()
        finally:
            connection.close()
        report = validate_snapshot(broken, expected_docs=2)
        self.assertFalse(report.ok)
        self.assertIn("index_alignment", [check.name for check in report.failures])
        detail = dict((c.name, c.detail) for c in report.checks)["index_alignment"]
        self.assertIn("duplicate_fts_pmids=1", detail)
        self.assertIn("unindexed_docs=1", detail)

    def test_gate_accepts_healthy_snapshot(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        report = validate_snapshot(self.store.active_path(), expected_docs=2)
        self.assertTrue(report.ok, report.as_dict())


class TestSourceIdentity(unittest.TestCase):
    def test_parse_pubmed_filename(self) -> None:
        self.assertEqual(parse_pubmed_filename("pubmed25n0001.xml.gz"), ("baseline", "25", 1))
        self.assertEqual(parse_pubmed_filename("pubmed25in0042.xml"), ("update", "25", 42))
        with self.assertRaises(ValueError):
            parse_pubmed_filename("notes.txt")

    def test_manifest_reports_duplicates_and_gaps(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = _write_gz(root / "pubmed25in0001.xml.gz", UPDATE1_XML)
            second = _write_gz(root / "pubmed25in0001.xml", UPDATE1_XML)
            _write_gz(root / "pubmed25in0003.xml.gz", UPDATE2_XML)
            (root / "unrecognized.xml").write_bytes(UPDATE1_XML)
            manifest = build_source_manifest([first, second, root / "pubmed25in0003.xml.gz"])
            self.assertEqual([f.sequence for f in manifest.files], [1, 3])
            self.assertEqual(manifest.duplicates[0][0], "pubmed25in0001.xml")
            self.assertTrue(manifest.sequence_gaps)
            named = build_source_manifest([root / "unrecognized.xml"])
            self.assertEqual(named.rejected[0][0], "unrecognized.xml")
            self.assertEqual(
                named.rejected[0][1], "unrecognized PubMed file name: unrecognized.xml"
            )

    def test_events_iterator_yields_upserts_then_deletes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            source = _write_gz(Path(directory) / "update.xml.gz", UPDATE1_XML)
            events = list(iter_pubmed_events(source))
            self.assertEqual([kind for kind, _ in events], ["upsert", "upsert", "delete"])
            self.assertEqual(events[0][1]["pmid"], "111")
            self.assertEqual(events[2][1], "222")


class TestSourceIdentityDrift(CoordinatorTestBase):
    def test_apply_refuses_bytes_that_drift_from_manifest_fingerprint(self) -> None:
        """Content replaced on disk after manifest building cannot be applied."""
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        update = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)

        def lying_sha256(path: object, _real=source_manifest.sha256_file):
            if Path(path).name == "pubmed25in0001.xml.gz":  # type: ignore[union-attr]
                return "f" * 64
            return _real(path)

        with mock.patch.object(source_manifest, "sha256_file", lying_sha256):
            with self.assertRaises(IngestAbortedError) as context:
                run_ingestion(self.store, [update])
        self.assertIn("source identity drift", str(context.exception))
        self.assertIn("quarantined", str(context.exception))
        self.assertEqual(self.store.active_generation(), "000001")
        self.assertEqual(set(_docs(self.store.active_path())), {"111", "222"})
        self.assertFalse(self.store.staging_dir.exists())

    def test_on_disk_tamper_between_planning_and_apply_is_refused(self) -> None:
        """The file bytes are actually rewritten on disk after the source
        manifest is planned but before they are applied; the immediate
        re-verification must refuse and the active snapshot must survive."""
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        update = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)
        tampered_bytes = gzip.compress(
            _xml(_article("999", "Swapped after planning", "Tampered."))
        )
        original_build = update_coordinator.source_manifest.build_source_manifest

        def tampering_build(*args, **kwargs):
            manifest = original_build(*args, **kwargs)
            update.write_bytes(tampered_bytes)
            return manifest

        with mock.patch.object(
            update_coordinator.source_manifest,
            "build_source_manifest",
            tampering_build,
        ):
            with self.assertRaises(IngestAbortedError) as context:
                run_ingestion(self.store, [update])
        self.assertIn("quarantined", str(context.exception).lower())
        self.assertEqual(self.store.active_generation(), "000001")
        self.assertEqual(set(_docs(self.store.active_path())), {"111", "222"})
        self.assertFalse(self.store.staging_dir.exists())
        self.assertNotIn("999", _docs(self.store.active_path()))

    def test_verify_source_identity_rejects_size_and_sha_drift(self) -> None:
        update = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)
        source = build_source_manifest([update]).files[0]
        drifted = self._source("pubmed25in0001-drift.xml.gz", UPDATE1_XML + b"tail")
        with self.assertRaisesRegex(ValueError, "size"):
            update_coordinator._verify_source_identity(
                SourceFile(
                    path=str(drifted),
                    filename=source.filename,
                    kind=source.kind,
                    release=source.release,
                    sequence=source.sequence,
                    sha256=source.sha256,
                    size_bytes=source.size_bytes,
                )
            )
        with self.assertRaisesRegex(ValueError, "sha256"):
            update_coordinator._verify_source_identity(
                SourceFile(
                    path=str(update),
                    filename=source.filename,
                    kind=source.kind,
                    release=source.release,
                    sequence=source.sequence,
                    sha256="0" * 64,
                    size_bytes=source.size_bytes,
                )
            )


class TestTombstoneLifecycle(CoordinatorTestBase):
    def _ledger(self) -> list[tuple[str, str]]:
        connection = sqlite3.connect(f"file:{self.store.active_path()}?mode=ro", uri=True)
        try:
            return connection.execute(
                "SELECT pmid, source_file FROM deletion_ledger ORDER BY pmid"
            ).fetchall()
        finally:
            connection.close()

    def test_deletes_write_ledger_and_block_silent_reinstatement(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        update = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)
        run_ingestion(self.store, [baseline])
        run_ingestion(self.store, [update])
        self.assertEqual(self._ledger(), [("222", "pubmed25in0001.xml.gz")])

        reinstatement = self._source("pubmed25in0002.xml.gz", REINSTATE_XML)
        with self.assertRaises(IngestAbortedError) as context:
            run_ingestion(self.store, [reinstatement])
        self.assertIn("tombstoned", str(context.exception))
        # aborted inside the file transaction: snapshot untouched, no promotion
        self.assertEqual(set(_docs(self.store.active_path())), {"111", "333"})

    def test_absent_pmid_deletion_still_tombstones(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        run_ingestion(self.store, [self._source("pubmed25in0001.xml.gz", UPDATE2_XML)])
        self.assertEqual(self._ledger(), [("999", "pubmed25in0001.xml.gz")])

    def test_explicit_reinstatement_applies_and_clears_ledger(self) -> None:
        run_ingestion(self.store, [self._source("pubmed25n0001.xml.gz", BASELINE_XML)])
        run_ingestion(self.store, [self._source("pubmed25in0001.xml.gz", UPDATE1_XML)])
        reinstatement = self._source("pubmed25in0002.xml.gz", REINSTATE_XML)
        result = run_ingestion(self.store, [reinstatement], allow_reinstate=True)
        self.assertTrue(result.promoted)
        self.assertEqual(result.records["new"], 1)
        docs = _docs(self.store.active_path())
        self.assertEqual(set(docs), {"111", "222", "333"})
        self.assertEqual(docs["222"], "Oncology screening restored")
        self.assertEqual(self._ledger(), [])

    def test_reinstatement_in_same_file_loses_to_deletion(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        both = self._source(
            "pubmed25in0001.xml.gz",
            _xml(
                _article("222", "Oncology resurgent", "Re-added before delete."),
                deletes=("222",),
            ),
        )
        run_ingestion(self.store, [baseline])
        run_ingestion(self.store, [both])
        docs = _docs(self.store.active_path())
        self.assertNotIn("222", docs)
        self.assertEqual(self._ledger(), [("222", "pubmed25in0001.xml.gz")])


class TestRecordSourceProvenance(CoordinatorTestBase):
    def test_upsert_revision_and_deletion_retain_source_lineage(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        update = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)
        baseline_source = build_source_manifest([baseline]).files[0]
        update_source = build_source_manifest([update]).files[0]

        run_ingestion(self.store, [baseline])
        run_ingestion(self.store, [update])
        database = self.store.active_path()

        revised = source_history(database, "111")
        self.assertEqual([event["action"] for event in revised], ["upsert", "upsert"])
        self.assertEqual(
            [event["source_file"] for event in revised],
            ["pubmed25n0001.xml.gz", "pubmed25in0001.xml.gz"],
        )
        self.assertEqual(
            [event["source_sha256"] for event in revised],
            [baseline_source.sha256, update_source.sha256],
        )
        self.assertTrue(all(len(str(event["content_sha256"])) == 64 for event in revised))
        self.assertEqual(revised[-1]["source_kind"], "update")
        self.assertEqual(revised[-1]["source_release"], "25")

        deleted = source_history(database, "222")
        self.assertEqual([event["action"] for event in deleted], ["upsert", "delete"])
        self.assertEqual(deleted[-1]["source_file"], "pubmed25in0001.xml.gz")
        self.assertEqual(deleted[-1]["source_sha256"], update_source.sha256)
        self.assertEqual(deleted[-1]["content_sha256"], deleted[0]["content_sha256"])

    def test_unknown_pmid_has_empty_history(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        self.assertEqual(source_history(self.store.active_path(), "does-not-exist"), [])


class TestJournalSchemaUpgrade(unittest.TestCase):
    def test_existing_journal_adds_rejected_record_counter(self) -> None:
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        connection.execute(
            """CREATE TABLE ingest_files (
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
            )"""
        )
        ingest_journal.initialize_journal(connection)
        columns = {
            row[1] for row in connection.execute("PRAGMA table_info(ingest_files)")
        }
        self.assertIn("records_rejected", columns)
        self.assertEqual(
            connection.execute("PRAGMA user_version").fetchone()[0],
            ingest_journal.JOURNAL_SCHEMA_VERSION,
        )


class TestRejectedRecordPositions(CoordinatorTestBase):
    def test_rejections_keep_original_pubmed_article_positions(self) -> None:
        invalid = (
            "<PubmedArticle><MedlineCitation><PMID>123</PMID>"
            "</MedlineCitation></PubmedArticle>"
        )
        xml = _xml(
            _article("111", "Valid first", "Abstract one."),
            invalid,
            _article("222", "", ""),
            _article("333", "Valid last", "Abstract three."),
        )
        source = self._source("pubmed25n0001.xml.gz", xml)

        result = run_ingestion(self.store, [source])
        self.assertTrue(result.promoted)

        connection = sqlite3.connect(f"file:{self.store.active_path()}?mode=ro", uri=True)
        try:
            rows = connection.execute(
                "SELECT position, pmid, reason FROM rejected_records ORDER BY position"
            ).fetchall()
        finally:
            connection.close()

        self.assertEqual(
            rows,
            [
                (2, "123", "missing MedlineCitation/Article"),
                (3, "222", "empty title and abstract"),
            ],
        )
        self.assertEqual(result.records["rejected"], 2)
        self.assertEqual(result.records["skipped_empty"], 1)
        journal = sqlite3.connect(f"file:{self.store.active_path()}?mode=ro", uri=True)
        try:
            self.assertEqual(
                journal.execute(
                    "SELECT records_rejected FROM ingest_files WHERE filename=?",
                    ("pubmed25n0001.xml.gz",),
                ).fetchone()[0],
                2,
            )
        finally:
            journal.close()



class TestG066SourceBinding(CoordinatorTestBase):
    def test_decompressed_size_limit_aborts_without_snapshot_promotion(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        prior_generation = self.store.active_generation()
        update = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)

        with mock.patch.object(update_coordinator, "DEFAULT_MAX_DECOMPRESSED_BYTES", 64):
            with self.assertRaises(IngestAbortedError):
                run_ingestion(self.store, [update])

        self.assertEqual(self.store.active_generation(), prior_generation)
        self.assertFalse(self.store.staging_dir.exists())
        self.assertEqual(set(_docs(self.store.active_path())), {"111", "222"})
        self.assertEqual(
            [name for name, _ in _applied_rows(self.store.active_path())],
            ["pubmed25n0001.xml.gz"],
        )

    def test_path_replacement_after_open_is_rejected_without_promotion(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        prior_generation = self.store.active_generation()
        update = self._source("pubmed25in0001.xml.gz", UPDATE1_XML)
        replacement = self.root / "replacement.xml.gz"
        _write_gz(replacement, _xml(_article("777", "Replacement", "Different bytes.")))
        original_iter = update_coordinator.iter_pubmed_events

        def replace_then_parse(path: str | Path, *, stream: object = None):
            # Replace the directory entry after the coordinator has opened
            # its raw descriptor; the open descriptor still references the
            # original inode, while the path now names the replacement.
            replacement.replace(Path(path))
            yield from original_iter(path, stream=stream)

        with mock.patch.object(
            update_coordinator, "iter_pubmed_events", side_effect=replace_then_parse
        ):
            with self.assertRaises(IngestAbortedError):
                run_ingestion(self.store, [update])

        self.assertEqual(self.store.active_generation(), prior_generation)
        self.assertFalse(self.store.staging_dir.exists())
        self.assertEqual(set(_docs(self.store.active_path())), {"111", "222"})
        self.assertEqual(
            [name for name, _ in _applied_rows(self.store.active_path())],
            ["pubmed25n0001.xml.gz"],
        )

    def test_gzip_crc_failure_rolls_back_file_and_preserves_active_snapshot(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        prior_generation = self.store.active_generation()
        prior_docs = _docs(self.store.active_path())
        corrupt = self.root / "pubmed25in0001.xml.gz"
        payload = bytearray(gzip.compress(UPDATE1_XML))
        payload[-8] ^= 0x01  # corrupt the GZIP CRC32 trailer, not the XML payload
        corrupt.write_bytes(payload)

        with self.assertRaises(IngestAbortedError) as context:
            run_ingestion(self.store, [corrupt])

        self.assertIn("CRC", str(context.exception))
        self.assertEqual(self.store.active_generation(), prior_generation)
        self.assertEqual(_docs(self.store.active_path()), prior_docs)
        self.assertEqual(
            [name for name, _ in _applied_rows(self.store.active_path())],
            ["pubmed25n0001.xml.gz"],
        )
        self.assertFalse(self.store.staging_dir.exists())
        self.assertTrue(self.store.quarantine_dir.exists())

    def test_truncated_xml_rolls_back_file_and_preserves_active_snapshot(self) -> None:
        baseline = self._source("pubmed25n0001.xml.gz", BASELINE_XML)
        run_ingestion(self.store, [baseline])
        prior_generation = self.store.active_generation()
        prior_docs = _docs(self.store.active_path())
        truncated = self._source(
            "pubmed25in0001.xml.gz",
            _xml(
                _article("444", "Incomplete XML", "This document is deliberately truncated.")
            )[:-20],
        )

        with self.assertRaises(IngestAbortedError) as context:
            run_ingestion(self.store, [truncated])

        self.assertIn("no element found", str(context.exception))
        self.assertNotIn("CRC", str(context.exception))
        self.assertEqual(self.store.active_generation(), prior_generation)
        self.assertEqual(_docs(self.store.active_path()), prior_docs)
        self.assertEqual(
            [name for name, _ in _applied_rows(self.store.active_path())],
            ["pubmed25n0001.xml.gz"],
        )
        self.assertFalse(self.store.staging_dir.exists())
        self.assertTrue(self.store.quarantine_dir.exists())


    def test_non_pubmed_xml_root_is_rejected_without_promotion(self) -> None:
        baseline = self._source(
            "pubmed25n0001.xml.gz",
            b"<NotPubmed><PubmedArticle/></NotPubmed>",
        )
        with self.assertRaises(IngestAbortedError) as context:
            run_ingestion(self.store, [baseline])
        self.assertIn("expected PubmedArticleSet root", str(context.exception))
        self.assertIsNone(self.store.active_generation())
        self.assertFalse(self.store.staging_dir.exists())


if __name__ == "__main__":
    unittest.main()

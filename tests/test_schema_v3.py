"""Tests for Schema v3 external-content FTS5, normalized provenance & migration."""
from __future__ import annotations

import gzip
import hashlib
import json
import sqlite3
import tempfile
import unittest
import unittest.mock
from pathlib import Path

from spark import (
    doctor,
    ingest,
    integrity,
    provenance,
    retrieval,
    schema_v3,
    snapshot_manager,
    update_coordinator,
)


def _write_gz(path: Path, body: str) -> Path:
    with gzip.open(path, "wb") as handle:
        handle.write(body.encode("utf-8"))
    return path


def _make_baseline_xml(count: int) -> str:
    parts = ['<?xml version="1.0" encoding="utf-8"?><PubmedArticleSet>']
    abstract_pad = (
        "Multicenter randomized study assessing insulin efficacy, glycemic control "
        "and long-term cardiovascular safety outcomes. "
    ) * 4
    for i in range(1, count + 1):
        if i == 1:
            parts.append(
                "<PubmedArticle><MedlineCitation><PMID>1</PMID><Article>"
                "<Journal><Title>Lancet</Title>"
                "<JournalIssue><PubDate><Year>2025</Year></PubDate></JournalIssue></Journal>"
                "<ArticleTitle>العلاج الدوائي لمرض السكري</ArticleTitle>"
                "<Abstract><AbstractText>"
                "تقييم فعالية الأنسولين في علاج داء السكري."
                "</AbstractText></Abstract>"
                "<Language>ara</Language></Article>"
                "</MedlineCitation></PubmedArticle>"
            )
            continue
        parts.append(
            f"<PubmedArticle><MedlineCitation><PMID>{i}</PMID><Article>"
            "<Journal><Title>NEJM</Title>"
            f"<JournalIssue><PubDate><Year>{2020 + (i % 7)}</Year></PubDate></JournalIssue>"
            "</Journal>"
            f"<ArticleTitle>Insulin study {i} in diabetes mellitus</ArticleTitle>"
            f"<Abstract><AbstractText>{abstract_pad}</AbstractText></Abstract>"
            "<Language>eng</Language></Article>"
            "<MeshHeadingList><MeshHeading>"
            "<DescriptorName>Diabetes Mellitus</DescriptorName>"
            "</MeshHeading></MeshHeadingList>"
            "</MedlineCitation></PubmedArticle>"
        )
    parts.append("</PubmedArticleSet>")
    return "".join(parts)


UPDATE_XML = (
    '<?xml version="1.0" encoding="utf-8"?><PubmedArticleSet>'
    "<PubmedArticle><MedlineCitation><PMID>2</PMID><Article>"
    "<Journal><Title>JAMA</Title>"
    "<JournalIssue><PubDate><Year>2027</Year></PubDate></JournalIssue></Journal>"
    "<ArticleTitle>Revised insulin trial 2</ArticleTitle>"
    "<Abstract><AbstractText>Updated conclusion after follow-up.</AbstractText></Abstract>"
    "<Language>eng</Language></Article>"
    "<MeshHeadingList><MeshHeading><DescriptorName>Insulin</DescriptorName>"
    "</MeshHeading></MeshHeadingList>"
    "</MedlineCitation></PubmedArticle>"
    "<PubmedArticle><MedlineCitation><PMID>999</PMID><Article>"
    "<Journal><Title>BMJ</Title>"
    "<JournalIssue><PubDate><Year>2027</Year></PubDate></JournalIssue></Journal>"
    "<ArticleTitle>Brand new citation 999</ArticleTitle>"
    "<Abstract><AbstractText>Added after v3 migration.</AbstractText></Abstract>"
    "<Language>eng</Language></Article></MedlineCitation></PubmedArticle>"
    "<DeleteCitation><PMID>3</PMID></DeleteCitation>"
    "</PubmedArticleSet>"
)


class TestSchemaV3MigrationAndLifecycle(unittest.TestCase):
    def test_migrate_v2_to_v3_saves_space_preserves_history_and_stays_v3_native(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            base = _write_gz(root / "pubmed27n0001.xml.gz", _make_baseline_xml(400))
            upd = _write_gz(root / "pubmed27n1400.xml.gz", UPDATE_XML)
            store = snapshot_manager.SnapshotStore(root / "snaps")
            update_coordinator.run_ingestion(
                store, [base], update_starts={"27": 1400}, verify_md5=False
            )
            db = store.active_path()
            assert db is not None

            conn = sqlite3.connect(db)
            try:
                before_rows = conn.execute(
                    "SELECT * FROM record_source_history ORDER BY id"
                ).fetchall()
            finally:
                conn.close()

            report = schema_v3.migrate_to_v3(store.root)
            self.assertTrue(report["ok"])
            self.assertFalse(report["already_v3"])
            self.assertEqual(report["schema_version"], "3")
            self.assertEqual(report["docs_count"], 400)
            self.assertEqual(report["source_blobs_count"], 1)
            self.assertEqual(report["events_migrated"], 400)
            self.assertGreater(report["bytes_saved"], 0)
            self.assertGreater(report["savings_pct"], 15.0)

            again = schema_v3.migrate_to_v3(store.root)
            self.assertTrue(again["ok"])
            self.assertTrue(again["already_v3"])

            conn = sqlite3.connect(db)
            try:
                after_rows = conn.execute(
                    "SELECT * FROM record_source_history ORDER BY id"
                ).fetchall()
                obj_type = conn.execute(
                    "SELECT type FROM sqlite_master WHERE name='record_source_history'"
                ).fetchone()[0]
                fts_sql = conn.execute(
                    "SELECT sql FROM sqlite_master WHERE name='docs_fts'"
                ).fetchone()[0]
            finally:
                conn.close()
            self.assertEqual(obj_type, "view")
            self.assertIn("docs_fts_content", fts_sql)
            self.assertEqual(after_rows, before_rows)

            self.assertEqual(
                [h["pmid"] for h in retrieval.search(db, "الانسولين", language="ara")],
                ["1"],
            )
            ev = provenance.verify_evidence(db, "1", "فعالية الأنسولين")
            self.assertTrue(ev["quote_found"])
            self.assertTrue(ev["record_integrity_valid"])
            self.assertEqual(len(provenance.source_history(db, "2")), 1)

            diag = doctor.run_doctor(store.root, verify_integrity=True)
            self.assertTrue(diag["ok"])
            self.assertEqual(diag["database"]["schema_version"], "3")
            self.assertTrue(diag["database"]["external_content_fts"])
            self.assertEqual(diag["database"]["counts"]["source_blobs"], 1)

            update_coordinator.run_ingestion(
                store, [upd], update_starts={"27": 1400}, verify_md5=False
            )
            db2 = store.active_path()
            assert db2 is not None
            gate = integrity.validate_snapshot(db2)
            self.assertTrue(gate.ok, gate.as_dict())
            self.assertEqual(
                [
                    h["pmid"]
                    for h in retrieval.search(db2, "Revised insulin trial 2", match_mode="and")
                ],
                ["2"],
            )
            self.assertEqual(
                retrieval.search(db2, "Insulin study 3", match_mode="and"), []
            )
            self.assertEqual(
                [
                    h["pmid"]
                    for h in retrieval.search(db2, "Brand new citation 999", match_mode="and")
                ],
                ["999"],
            )
            hist2 = provenance.source_history(db2, "2")
            self.assertEqual([h["action"] for h in hist2], ["upsert", "upsert"])
            hist3 = provenance.source_history(db2, "3")
            self.assertEqual([h["action"] for h in hist3], ["upsert", "delete"])

    def test_legacy_ingest_stays_v3_native_and_updates_source_blob_sha(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            base = _write_gz(root / "pubmed27n0001.xml.gz", _make_baseline_xml(20))
            upd = _write_gz(root / "pubmed27n1400.xml.gz", UPDATE_XML)
            db = root / "legacy.db"
            ingest.ingest_file(base, db)
            report = schema_v3.migrate_to_v3(db)
            self.assertTrue(report["ok"])

            ingest.ingest_file(upd, db)
            gate = integrity.validate_snapshot(db)
            bad_checks = [
                c.name for c in gate.checks
                if not c.ok and c.name != "journal_clean"
            ]
            self.assertEqual(bad_checks, [], gate.as_dict())
            expected_sha = provenance.sha256_file(upd)
            hist999 = provenance.source_history(db, "999")
            self.assertEqual(len(hist999), 1)
            self.assertEqual(hist999[0]["source_sha256"], expected_sha)
            self.assertEqual(hist999[0]["source_size_bytes"], upd.stat().st_size)

    def test_failed_migration_leaves_original_database_untouched(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bad = Path(directory) / "not_spark.db"
            conn = sqlite3.connect(bad)
            conn.execute("CREATE TABLE unrelated(x INTEGER)")
            conn.commit()
            conn.close()
            before_bytes = bad.read_bytes()
            with self.assertRaises(ValueError):
                schema_v3.migrate_to_v3(bad)
            self.assertEqual(bad.read_bytes(), before_bytes)
            self.assertFalse(
                bad.with_name(f".{bad.name}.v3-migrating.db").exists()
            )

    def test_migration_checkpoints_uncommitted_wal_before_staging(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "spark.db"
            xml = _write_gz(
                Path(directory) / "baseline.xml.gz",
                _make_baseline_xml(6),
            )
            ingest.ingest_file(xml, db)
            # Force WAL mode and keep a second connection open so the final
            # close does NOT checkpoint the committed writes back into the
            # main file: the WAL sidecar must still hold real data at the
            # moment migrate_to_v3 starts.
            reader = sqlite3.connect(db)
            reader.execute("SELECT 1").fetchone()
            writer = sqlite3.connect(db)
            writer.execute("PRAGMA journal_mode=WAL")
            # Mirror ingest.py's content digest so the integrity gate stays
            # satisfied; only the WAL-vs-mainfile placement is under test.
            title, abstract = (
                "WAL-only committed title",
                "WAL-only committed abstract",
            )
            mesh_json, doi, pmcid = (
                writer.execute(
                    "SELECT mesh_json, doi, pmcid FROM docs WHERE pmid=2"
                ).fetchone()
            )
            digest = hashlib.sha256(
                json.dumps(
                    ["2", title, abstract, doi, pmcid, json.loads(mesh_json)],
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode()
            ).hexdigest()
            writer.execute(
                "UPDATE docs SET title=?, abstract=?, content_sha256=? WHERE pmid=2",
                (title, abstract, digest),
            )
            writer.commit()
            wal = db.with_name(db.name + "-wal")
            self.assertTrue(wal.exists() and wal.stat().st_size > 0)

            report = schema_v3.migrate_to_v3(db)
            self.assertTrue(report["ok"])
            self.assertFalse(wal.exists())

            reader2 = sqlite3.connect(db)
            try:
                title = reader2.execute(
                    "SELECT title FROM docs WHERE pmid=2"
                ).fetchone()[0]
            finally:
                reader2.close()
            reader.close()
            writer.close()
            self.assertEqual(title, "WAL-only committed title")
            # Migrated index stays fully searchable after the checkpoint fix.
            hits = retrieval.search(db, "WAL-only committed title")
            self.assertEqual([h["pmid"] for h in hits], ["2"])


    def _assert_snapshot_healthy(self, db: Path) -> None:
        """Assert every integrity check passes, ignoring journal_clean for
        standalone ingest databases that legitimately have no journal tables
        (same rule the migration gate itself applies)."""
        failing = [
            c.name
            for c in integrity.validate_snapshot(db).checks
            if not c.ok and c.name != "journal_clean"
        ]
        self.assertEqual(failing, [])

    def _snapshot_counts(self, db: Path) -> dict[str, int]:
        connection = sqlite3.connect(db)
        try:
            counts = {
                "docs": connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0],
                "rejected": connection.execute(
                    "SELECT COUNT(*) FROM rejected_records"
                ).fetchone()[0],
            }
        finally:
            connection.close()
        return counts

    PINNED_UPDATE_XML = (
        '<?xml version="1.0" encoding="utf-8"?><PubmedArticleSet>'
        "<PubmedArticle><MedlineCitation><PMID>1</PMID><Article>"
        "<Journal><Title>JAMA</Title>"
        "<JournalIssue><PubDate><Year>2027</Year></PubDate></JournalIssue></Journal>"
        "<ArticleTitle>WAL-committed revised title</ArticleTitle>"
        "<Abstract><AbstractText>Committed inside the WAL while a reader "
        "pins an older snapshot.</AbstractText></Abstract>"
        "<Language>eng</Language></Article>"
        "</MedlineCitation></PubmedArticle></PubmedArticleSet>"
    )

    def test_pinned_reader_blocks_wal_checkpoint_and_migration_refuses(self) -> None:
        """A reader whose snapshot predates committed WAL frames pins the
        WAL: the TRUNCATE checkpoint cannot move the frames, the migration
        must refuse, and the original database must stay fully intact.

        The WAL write goes through the real ingestion path so docs, FTS and
        content hashes stay mutually consistent (any divergence must be
        attributable to the checkpoint refusal, not to the test mutation).
        """
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "spark.db"
            xml = _write_gz(
                Path(directory) / "baseline.xml.gz", _make_baseline_xml(5)
            )
            ingest.ingest_file(xml, db)
            before_counts = self._snapshot_counts(db)

            writer = sqlite3.connect(db)
            writer.execute("PRAGMA journal_mode=WAL")
            reader = sqlite3.connect(db)
            # Reader opens its snapshot BEFORE the ingestion commits, so the
            # committed frames sit outside its read mark.
            reader.execute("BEGIN")
            reader.execute("SELECT COUNT(*) FROM docs").fetchone()
            update = _write_gz(
                Path(directory) / "pinned_update.xml.gz", self.PINNED_UPDATE_XML
            )
            ingest.ingest_file(update, db)
            wal = db.with_name(db.name + "-wal")
            self.assertTrue(wal.exists() and wal.stat().st_size > 0)
            try:
                with self.assertRaises(TimeoutError):
                    schema_v3.migrate_to_v3(db, lock_timeout=1.0)
            finally:
                reader.rollback()
                reader.close()
                writer.close()

            # Refused migration leaves the original untouched and complete.
            self.assertEqual(self._snapshot_counts(db), before_counts)
            connection = sqlite3.connect(db)
            try:
                self.assertFalse(provenance.is_schema_v3(connection))
                self.assertEqual(
                    connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0],
                    before_counts["docs"],
                )
            finally:
                connection.close()

            # Reader released: checkpoint completes and the committed WAL
            # write survives the migration losslessly.
            report = schema_v3.migrate_to_v3(db, lock_timeout=10.0)
            self.assertTrue(report["ok"])
            self.assertFalse(wal.exists())
            self.assertEqual(self._snapshot_counts(db), before_counts)
            self._assert_snapshot_healthy(db)
            hits = retrieval.search(db, "WAL-committed revised title")
            self.assertEqual([h["pmid"] for h in hits], ["1"])

    def test_wal_sidecar_with_inconsistent_content_fails_integrity_gate(self) -> None:
        """Committed WAL frames that break record content hashes must fail
        the migration integrity gate before the original is replaced. The
        original stays byte-intact and keeps its record counts; the residual
        FTS/hash divergence is the simulated corruption itself, so snapshot
        health is deliberately not asserted here."""
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "spark.db"
            xml = _write_gz(
                Path(directory) / "baseline.xml.gz", _make_baseline_xml(5)
            )
            ingest.ingest_file(xml, db)
            before_counts = self._snapshot_counts(db)
            writer = sqlite3.connect(db)
            writer.execute("PRAGMA journal_mode=WAL")
            # Break the content digest on purpose: title changed, hash not.
            writer.execute(
                "UPDATE docs SET title='untracked mutation' WHERE pmid=1"
            )
            writer.commit()
            wal = db.with_name(db.name + "-wal")
            self.assertTrue(wal.exists() and wal.stat().st_size > 0)
            try:
                with self.assertRaises(RuntimeError):
                    schema_v3.migrate_to_v3(db, lock_timeout=5.0)
            finally:
                writer.close()
            self.assertEqual(self._snapshot_counts(db), before_counts)
            self.assertFalse(wal.exists())

    def test_staging_copy_failure_leaves_original_intact(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "spark.db"
            xml = _write_gz(
                Path(directory) / "baseline.xml.gz", _make_baseline_xml(4)
            )
            ingest.ingest_file(xml, db)
            before_counts = self._snapshot_counts(db)
            staging = db.with_name(f".{db.name}.v3-migrating.db")

            with unittest.mock.patch(
                "spark.schema_v3._stage_snapshot_copy",
                side_effect=OSError("simulated staging I/O failure"),
            ):
                with self.assertRaises(OSError):
                    schema_v3.migrate_to_v3(db, lock_timeout=5.0)

            self.assertFalse(staging.exists())
            self.assertEqual(self._snapshot_counts(db), before_counts)
            self._assert_snapshot_healthy(db)
            connection = sqlite3.connect(db)
            try:
                self.assertFalse(
                    provenance.is_schema_v3(connection),
                    "original must still be pre-migration after staging failure",
                )
            finally:
                connection.close()
            self.assertNotEqual(db.read_bytes(), b"")

    def test_replace_failure_leaves_original_intact_and_no_data_loss(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "spark.db"
            xml = _write_gz(
                Path(directory) / "baseline.xml.gz", _make_baseline_xml(4)
            )
            ingest.ingest_file(xml, db)
            before_counts = self._snapshot_counts(db)
            original_rows = None
            connection = sqlite3.connect(db)
            try:
                original_rows = connection.execute(
                    "SELECT pmid, title FROM docs ORDER BY pmid"
                ).fetchall()
            finally:
                connection.close()
            staging = db.with_name(f".{db.name}.v3-migrating.db")

            def failing_replace(src, dst):  # type: ignore[no-untyped-def]
                raise OSError("simulated atomic-replace failure")

            with unittest.mock.patch(
                "spark.schema_v3.os.replace", side_effect=failing_replace
            ):
                with self.assertRaises(OSError):
                    schema_v3.migrate_to_v3(db, lock_timeout=5.0)

            self.assertFalse(staging.exists())
            self.assertEqual(self._snapshot_counts(db), before_counts)
            connection = sqlite3.connect(db)
            try:
                self.assertEqual(
                    connection.execute(
                        "SELECT pmid, title FROM docs ORDER BY pmid"
                    ).fetchall(),
                    original_rows,
                )
            finally:
                connection.close()

            # Migrate again (with the real os.replace) to prove recovery.
            report = schema_v3.migrate_to_v3(db, lock_timeout=5.0)
            self.assertTrue(report["ok"])
            self.assertEqual(self._snapshot_counts(db), before_counts)

    def test_migration_preserves_record_and_history_counts(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db = Path(directory) / "spark.db"
            xml = _write_gz(
                Path(directory) / "baseline.xml.gz", _make_baseline_xml(30)
            )
            ingest.ingest_file(xml, db)
            before = self._snapshot_counts(db)
            before_history = sqlite3.connect(db).execute(
                "SELECT COUNT(*) FROM record_source_history"
            ).fetchone()[0]

            report = schema_v3.migrate_to_v3(db, lock_timeout=5.0)
            self.assertTrue(report["ok"])

            after = self._snapshot_counts(db)
            self.assertEqual(after["docs"], before["docs"])
            self.assertEqual(after["rejected"], before["rejected"])
            connection = sqlite3.connect(db)
            try:
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM record_source_history"
                    ).fetchone()[0],
                    before_history,
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM record_source_events_v3"
                    ).fetchone()[0],
                    before_history,
                )
                self.assertTrue(
                    connection.execute("PRAGMA integrity_check").fetchone()[0]
                    == "ok"
                )
            finally:
                connection.close()

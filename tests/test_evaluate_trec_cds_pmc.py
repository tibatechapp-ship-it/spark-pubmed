from __future__ import annotations

import hashlib
import io
import json
import sqlite3
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.evaluate_trec_cds_pmc import (
    TrecPmcEvalError,
    _logical_corpus_sha256,
    _pmcid_set_sha256,
    _verify_fts_integrity,
    _verify_qrels_membership,
    load_qrels,
    load_topics,
    run_evaluation,
)
from scripts.ingest_trec_cds_pmc import ingest_archive, initialize_database
from tests.test_ingest_trec_cds_pmc import build_verified_collection


class TestTrecPmcEvaluation(unittest.TestCase):
    def test_logical_corpus_hash_is_stable_and_content_sensitive(self):
        with sqlite3.connect(":memory:") as connection:
            connection.execute(
                """CREATE TABLE pmc_docs (
                    pmcid TEXT, title TEXT, abstract TEXT, body TEXT,
                    doc_sha256 TEXT, embedded_pmcid TEXT, source_bundle TEXT
                )"""
            )
            connection.execute(
                "INSERT INTO pmc_docs VALUES (?, ?, ?, ?, ?, ?, ?)",
                ("12345", "Title", "Abstract", "Body", "doc-hash", "12345", "bundle-00"),
            )
            first = _logical_corpus_sha256(connection)
            self.assertEqual(first, _logical_corpus_sha256(connection))
            connection.execute("UPDATE pmc_docs SET body='Changed body'")
            self.assertNotEqual(first, _logical_corpus_sha256(connection))

    def test_loads_official_topic_summaries(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "topics.xml"
            path.write_text(
                '<topics><topic number="1"><summary>clinical trial</summary></topic></topics>',
                encoding="utf-8",
            )
            with patch("scripts.evaluate_trec_cds_pmc.EXPECTED_TOPICS", 1):
                self.assertEqual(
                    load_topics(path), [{"number": "1", "summary": "clinical trial"}]
                )

    def test_topics_xml_with_entity_declarations_is_refused(self):
        payload = (
            b'<!DOCTYPE topics [<!ENTITY a "aaaaaaaaaa"><!ENTITY b "&a;&a;&a;&a;">]>'
            b"<topics><topic number=\"1\"><summary>&b;</summary></topic></topics>"
        )
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "topics.xml"
            path.write_bytes(payload)
            with (
                patch("scripts.evaluate_trec_cds_pmc.EXPECTED_TOPICS", 1),
                self.assertRaisesRegex(TrecPmcEvalError, "invalid or unsafe official topics XML"),
            ):
                load_topics(path)

    def test_rejects_non_ascii_topic_numbers_and_pmcids(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            topics = root / "topics.xml"
            topics.write_text(
                '<topics><topic number="\u0661"><summary>clinical trial</summary></topic></topics>',
                encoding="utf-8",
            )
            with (
                patch("scripts.evaluate_trec_cds_pmc.EXPECTED_TOPICS", 1),
                self.assertRaisesRegex(TrecPmcEvalError, "invalid topic number"),
            ):
                load_topics(topics)
            qrels = root / "qrels.txt"
            qrels.write_text("1 0 \u0661 2\n", encoding="utf-8")
            with self.assertRaisesRegex(TrecPmcEvalError, "numeric PMCID"):
                load_qrels(qrels)

    def test_and_or_arms_on_a_verified_collection_produce_frozen_artifacts(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            imported = build_verified_collection(
                root, texts={"12341": "Randomized treatment body evidence"}
            )
            database = root / "trec.sqlite3"
            topics = root / "topics.xml"
            topics.write_text(
                "<topics><topic number=\"1\"><summary>treatment body</summary></topic></topics>",
                encoding="utf-8",
            )
            qrels = root / "qrels.txt"
            qrels.write_text("1 0 12341 2\n1 0 12342 0\n", encoding="utf-8")
            rankings = {}
            for mode in ("and", "or"):
                with (
                    patch("scripts.evaluate_trec_cds_pmc.EXPECTED_TOPICS", 1),
                    patch("scripts.evaluate_trec_cds_pmc.EXPECTED_DOCS", 4),
                    patch("scripts.evaluate_trec_cds_pmc.EXPECTED_QRELS_JUDGMENTS", 2),
                    patch(
                        "scripts.evaluate_trec_cds_pmc.eval_harness.crosscheck_with_ir_measures",
                        return_value={"match": True, "measure": "ndcg@10"},
                    ),
                ):
                    report = run_evaluation(
                        database, topics, qrels, root / "out", limit=10, mode=mode
                    )
                freeze_path = root / "out" / f"freeze-{mode}.json"
                freeze = json.loads(freeze_path.read_text())
                out = root / "out"
                lines = (out / f"run-{mode}.trec").read_text().splitlines()
                rankings[mode] = [line.split()[2] for line in lines]
                self.assertTrue(all(line.split()[5] == "sparkpmc" for line in lines))
                ranks = [int(line.split()[3]) for line in lines]
                self.assertEqual(ranks, list(range(1, len(lines) + 1)))
                identity = imported["official_pmcid_set_sha256"]
                self.assertEqual(report["official_pmcid_set_sha256"], identity)
                self.assertEqual(freeze["official_pmcid_set_sha256"], identity)
                identity_hash = imported["source_identity_sha256"]
                self.assertEqual(freeze["source_identity_sha256"], identity_hash)
                self.assertEqual(freeze["metrics"], report["metrics"])
                runfile_hash = _sha256_of(out / f"run-{mode}.trec")
                self.assertEqual(freeze["artifacts"]["runfile"]["sha256"], runfile_hash)
                metrics_hash = _sha256_of(out / f"metrics-{mode}.json")
                self.assertEqual(freeze["artifacts"]["metrics"]["sha256"], metrics_hash)
                resources = report["resources"]
                self.assertGreaterEqual(resources["search_seconds"], 0)
                self.assertGreater(resources["peak_rss_bytes"], 0)
                self.assertGreater(resources["storage"]["database_bytes"], 0)
            # Strict AND returns only the document containing every term; OR also
            # returns documents matching one term, ranked after the full match.
            self.assertEqual(rankings["and"], ["12341"])
            self.assertEqual(rankings["or"][0], "12341")
            self.assertEqual(sorted(rankings["or"]), ["12340", "12341", "12342", "12343"])

    def test_qrels_membership_rejects_judgments_missing_from_corpus(self):
        with sqlite3.connect(":memory:") as connection:
            connection.execute("CREATE TABLE pmc_docs (pmcid TEXT PRIMARY KEY)")
            connection.execute("INSERT INTO pmc_docs VALUES ('12345')")
            with self.assertRaisesRegex(TrecPmcEvalError, "absent from the indexed corpus"):
                _verify_qrels_membership(
                    connection, {"1": {"12345": 2, "99999": 1}}
                )

    def test_fts_integrity_check_detects_external_content_index_drift(self):
        with sqlite3.connect(":memory:") as connection:
            initialize_database(connection)
            connection.execute(
                """INSERT INTO pmc_docs(
                       pmcid, title, abstract, body, doc_sha256, embedded_pmcid, source_bundle
                   ) VALUES ('12345', 'Title', '', 'Body', 'hash', '12345', 'bundle')"""
            )
            connection.execute(
                "INSERT INTO pmc_fts(pmc_fts) VALUES ('delete-all')"
            )
            with self.assertRaisesRegex(TrecPmcEvalError, "FTS5 integrity check failed"):
                _verify_fts_integrity(connection)

    def test_evaluation_rejects_unexpected_official_qrels_count(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            qrels = root / "qrels.txt"
            qrels.write_text("1 0 12345 2\n", encoding="utf-8")
            with (
                patch("scripts.evaluate_trec_cds_pmc.EXPECTED_QRELS_JUDGMENTS", 2),
                patch(
                    "scripts.evaluate_trec_cds_pmc.load_topics",
                    return_value=[{"number": "1", "summary": "test"}],
                ),
            ):
                with self.assertRaisesRegex(TrecPmcEvalError, "judgment count mismatch"):
                    # Count validation happens before the database is opened.
                    run_evaluation(
                        root / "missing.sqlite3", root / "missing-topics.xml",
                        qrels, root / "out",
                    )

    def test_qrels_keep_numeric_pmcid_document_keys(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "qrels.txt"
            path.write_text("1 0 12345 2\n", encoding="utf-8")
            self.assertEqual(load_qrels(path), {"1": {"12345": 2}})

    def test_rejects_non_numeric_qrels_document_ids(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "qrels.txt"
            path.write_text("1 0 PMC12345 2\n", encoding="utf-8")
            with self.assertRaisesRegex(TrecPmcEvalError, "numeric PMCID"):
                load_qrels(path)

    def test_full_corpus_gate_and_runfile_generation(self):
        nxml = (
            b'<article><front><article-meta>'
            b'<article-id pub-id-type="pmc">12345</article-id>'
            b'<title-group><article-title>Clinical trial evidence</article-title></title-group>'
            b'<abstract><p>Clinical trial abstract</p></abstract>'
            b'</article-meta></front><body><p>Randomized treatment evidence</p></body></article>'
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive_path = root / "pmc-text-00.tar.gz"
            with tarfile.open(archive_path, "w:gz") as archive:
                info = tarfile.TarInfo("12345.nxml")
                info.size = len(nxml)
                archive.addfile(info, io.BytesIO(nxml))
            database = root / "pmc.sqlite3"
            with sqlite3.connect(database) as connection:
                initialize_database(connection)
                ingest_archive(connection, archive_path)
                connection.executemany(
                    "INSERT INTO pmc_corpus_meta(key, value) VALUES (?, ?)",
                    [
                        ("snapshot_date", "2014-01-21"),
                        ("official_document_count", "1"),
                        ("source_manifest_sha256", "manifest-hash"),
                        ("source_identity_sha256", "identity-hash"),
                        ("official_pmcid_list_sha256", "pmcid-list-hash"),
                        ("official_pmcid_set_sha256", _pmcid_set_sha256(connection)),
                        ("logical_content_sha256", _logical_corpus_sha256(connection)),
                    ],
                )

            topics = root / "topics.xml"
            topics.write_text(
                '<topics><topic number="1"><summary>clinical trial</summary></topic></topics>',
                encoding="utf-8",
            )
            qrels = root / "qrels.txt"
            qrels.write_text("1 0 12345 2\n", encoding="utf-8")
            with (
                patch("scripts.evaluate_trec_cds_pmc.EXPECTED_TOPICS", 1),
                patch("scripts.evaluate_trec_cds_pmc.EXPECTED_DOCS", 1),
                patch("scripts.evaluate_trec_cds_pmc.EXPECTED_QRELS_JUDGMENTS", 1),
                patch(
                    "scripts.evaluate_trec_cds_pmc.eval_harness.crosscheck_with_ir_measures",
                    return_value={"match": True, "measure": "ndcg@10"},
                ),
            ):
                report = run_evaluation(
                    database, topics, qrels, root / "out", limit=10, mode="or"
                )
            self.assertEqual(report["corpus_documents"], 1)
            self.assertEqual(report["document_key"], "numeric PMCID; no PMCID-to-PMID remapping")
            self.assertTrue((root / "out" / "run-or.trec").is_file())
            self.assertTrue((root / "out" / "metrics-or.json").is_file())
            with sqlite3.connect(database) as connection:
                connection.execute("UPDATE pmc_docs SET body='tampered content'")
            with (
                patch("scripts.evaluate_trec_cds_pmc.EXPECTED_TOPICS", 1),
                patch("scripts.evaluate_trec_cds_pmc.EXPECTED_DOCS", 1),
                patch("scripts.evaluate_trec_cds_pmc.EXPECTED_QRELS_JUDGMENTS", 1),
                patch(
                    "scripts.evaluate_trec_cds_pmc.eval_harness.crosscheck_with_ir_measures",
                    return_value={"match": True, "measure": "ndcg@10"},
                ),
                self.assertRaisesRegex(TrecPmcEvalError, "FTS5 integrity check failed"),
            ):
                run_evaluation(database, topics, qrels, root / "out", limit=10, mode="or")


def _sha256_of(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def storage_wal(imported: dict) -> int:
    return imported["storage"]["wal_bytes"]


if __name__ == "__main__":
    unittest.main()

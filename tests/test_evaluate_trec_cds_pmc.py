from __future__ import annotations

import io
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
    load_qrels,
    load_topics,
    run_evaluation,
)
from scripts.ingest_trec_cds_pmc import ingest_archive, initialize_database


class TestTrecPmcEvaluation(unittest.TestCase):
    def test_logical_corpus_hash_is_stable_and_content_sensitive(self):
        with sqlite3.connect(":memory:") as connection:
            connection.execute(
                """CREATE TABLE pmc_docs (
                    pmcid TEXT, title TEXT, abstract TEXT, body TEXT,
                    doc_sha256 TEXT, source_bundle TEXT
                )"""
            )
            connection.execute(
                "INSERT INTO pmc_docs VALUES (?, ?, ?, ?, ?, ?)",
                ("12345", "Title", "Abstract", "Body", "doc-hash", "bundle-00"),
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
                patch(
                    "scripts.evaluate_trec_cds_pmc.eval_harness.crosscheck_with_ir_measures",
                    return_value={"match": True, "measure": "ndcg@10"},
                ),
                self.assertRaisesRegex(TrecPmcEvalError, "document content changed"),
            ):
                run_evaluation(database, topics, qrels, root / "out", limit=10, mode="or")


if __name__ == "__main__":
    unittest.main()

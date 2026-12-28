"""Tests for batch-4 upgrades: docs_meta, filters, eval stats, doctor, benchmark, API & 2027."""
from __future__ import annotations

import gzip
import json
import sqlite3
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from spark import (
    api_server,
    benchmark,
    doctor,
    evaluation,
    ingest,
    mesh,
    retrieval,
    snapshot_manager,
    source_manifest,
    update_coordinator,
)

SAMPLE_XML = (
    '<?xml version="1.0" encoding="utf-8"?><PubmedArticleSet>'
    '<PubmedArticle><MedlineCitation IndexingMethod="NotIndexed">'
    "<PMID>101</PMID><Article>"
    "<Journal><Title>Lancet</Title>"
    "<JournalIssue><PubDate><Year>2025</Year></PubDate></JournalIssue></Journal>"
    "<ArticleTitle>Insulin therapy in type 2 diabetes</ArticleTitle>"
    '<Abstract><AbstractText Label="RESULTS">Improved glycemic control.</AbstractText></Abstract>'
    "<Language>eng</Language>"
    "<AuthorList>"
    "<Author><LastName>Rahman</LastName><ForeName>Tariq</ForeName></Author>"
    "<Author><CollectiveName>SPARK Study Group</CollectiveName></Author>"
    "</AuthorList>"
    "<PublicationTypeList>"
    "<PublicationType>Randomized Controlled Trial</PublicationType>"
    "</PublicationTypeList>"
    "</Article>"
    "<MeshHeadingList><MeshHeading><DescriptorName>Diabetes Mellitus</DescriptorName>"
    "</MeshHeading></MeshHeadingList>"
    "</MedlineCitation></PubmedArticle>"
    "<PubmedArticle><MedlineCitation><PMID>102</PMID><Article>"
    "<Journal><Title>JAMA</Title>"
    "<JournalIssue><PubDate><MedlineDate>2021 Jan-Feb</MedlineDate></PubDate></JournalIssue>"
    "</Journal>"
    "<ArticleTitle>العلاج الدوائي لمرض السكري</ArticleTitle>"
    "<Abstract><AbstractText>تقييم فعالية الأنسولين في علاج السكري.</AbstractText></Abstract>"
    "<Language>ara</Language>"
    "<PublicationTypeList><PublicationType>Review</PublicationType></PublicationTypeList>"
    "</Article></MedlineCitation></PubmedArticle>"
    "<PubmedBookArticle><BookDocument><PMID>103</PMID>"
    "<Book><BookTitle>Clinical Handbook</BookTitle>"
    "<PubDate><Year>2027</Year></PubDate></Book>"
    "<ArticleTitle>Insulin dosing chapter</ArticleTitle>"
    "<Abstract><AbstractText>Updated dosing guideline for 2027.</AbstractText></Abstract>"
    "<Language>eng</Language>"
    "<PublicationType>Book Chapter</PublicationType>"
    "</BookDocument></PubmedBookArticle>"
    "</PubmedArticleSet>"
)

DELETE_XML = (
    '<?xml version="1.0" encoding="utf-8"?><PubmedArticleSet>'
    "<DeleteCitation><PMID>101</PMID></DeleteCitation>"
    "</PubmedArticleSet>"
)

MESH_2027_XML = (
    '<?xml version="1.0" encoding="utf-8"?>'
    '<DescriptorRecordSet LanguageCode="eng">'
    "<DescriptorRecord>"
    "<DescriptorUI>D003920</DescriptorUI>"
    "<DescriptorName><String>Diabetes Mellitus</String></DescriptorName>"
    "<TreeNumberList><TreeNumber>C19.246</TreeNumber></TreeNumberList>"
    "<ConceptList><Concept><TermList>"
    "<Term><String>Diabetes</String></Term>"
    "</TermList></Concept></ConceptList>"
    "</DescriptorRecord></DescriptorRecordSet>"
)


def _write_gz(path: Path, body: str) -> Path:
    with gzip.open(path, "wb") as handle:
        handle.write(body.encode("utf-8"))
    return path


class TestDocsMetaAndFacetedSearch(unittest.TestCase):
    def test_docs_meta_extraction_filters_and_deletion_cleanup(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            base = _write_gz(root / "pubmed27n0001.xml.gz", SAMPLE_XML)
            update = _write_gz(root / "pubmed27n1400.xml.gz", DELETE_XML)
            store = snapshot_manager.SnapshotStore(root / "snaps")
            update_coordinator.run_ingestion(
                store, [base], update_starts={"27": 1400}, verify_md5=False
            )
            db = store.active_path()
            assert db is not None

            # Verify bibliographic metadata including MedlineDate fallback & BookArticle
            doc101 = retrieval.fetch_document(db, "101")
            doc102 = retrieval.fetch_document(db, "102")
            doc103 = retrieval.fetch_document(db, "103")
            assert doc101 is not None and doc102 is not None and doc103 is not None
            self.assertEqual(doc101["meta"]["journal"], "Lancet")
            self.assertEqual(doc101["meta"]["pub_year"], 2025)
            self.assertEqual(doc101["meta"]["language"], "eng")
            self.assertEqual(doc101["meta"]["authors"], ["Tariq Rahman", "SPARK Study Group"])
            self.assertEqual(doc102["meta"]["pub_year"], 2021)
            self.assertEqual(doc102["meta"]["language"], "ara")
            self.assertEqual(doc103["meta"]["journal"], "Clinical Handbook")
            self.assertEqual(doc103["meta"]["pub_year"], 2027)

            # Composable filters on English & Arabic queries
            hits = retrieval.search(db, "insulin", year_from=2024, year_to=2026)
            self.assertEqual([h["pmid"] for h in hits], ["101"])
            hits_book = retrieval.search(db, "insulin", year_from=2027, pub_type="book")
            self.assertEqual([h["pmid"] for h in hits_book], ["103"])
            hits_journal = retrieval.search(db, "insulin", journal="lancet")
            self.assertEqual([h["pmid"] for h in hits_journal], ["101"])
            hits_ar = retrieval.search(db, "الانسولين", language="ara", year_from=2020)
            self.assertEqual([h["pmid"] for h in hits_ar], ["102"])
            hits_ar_empty = retrieval.search(db, "الانسولين", language="eng")
            self.assertEqual(hits_ar_empty, [])

            with self.assertRaises(ValueError):
                retrieval.search(db, "insulin", year_from=2026, year_to=2020)

            # Deletion removes docs_meta row as well
            update_coordinator.run_ingestion(
                store, [update], update_starts={"27": 1400}, verify_md5=False
            )
            db2 = store.active_path()
            assert db2 is not None
            conn = sqlite3.connect(db2)
            try:
                remaining = conn.execute(
                    "SELECT COUNT(*) FROM docs_meta WHERE pmid='101'"
                ).fetchone()[0]
            finally:
                conn.close()
            self.assertEqual(remaining, 0)

    def test_legacy_ingest_and_filter_fail_closed_without_docs_meta(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            base = _write_gz(root / "pubmed27n0001.xml.gz", SAMPLE_XML)
            legacy_db = root / "legacy.db"
            ingest.ingest_file(base, legacy_db)
            hits = retrieval.search(legacy_db, "insulin", language="eng", year_from=2025)
            self.assertEqual({h["pmid"] for h in hits}, {"101", "103"})

            # DB without docs_meta must fail closed when filters are passed
            bare_db = root / "bare.db"
            conn = sqlite3.connect(bare_db)
            try:
                conn.execute(
                    "CREATE TABLE docs(pmid TEXT PRIMARY KEY, title TEXT, abstract TEXT, "
                    "doi TEXT, pmcid TEXT, mesh_json TEXT, content_sha256 TEXT)"
                )
                conn.execute(
                    "CREATE VIRTUAL TABLE docs_fts USING fts5("
                    "pmid UNINDEXED, title, abstract, mesh)"
                )
                conn.commit()
            finally:
                conn.close()
            with self.assertRaises(ValueError):
                retrieval.search(bare_db, "insulin", year_from=2020)

    def test_pubmed_2027_manifest_and_mesh_2027_ingestion(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            base = _write_gz(root / "pubmed27n0001.xml.gz", SAMPLE_XML)
            update = _write_gz(root / "pubmed27n1400.xml.gz", DELETE_XML)
            manifest = source_manifest.build_source_manifest(
                [update, base], update_starts={"27": 1400}, verify_md5=False
            )
            self.assertEqual(
                [(s.filename, s.kind) for s in manifest.files],
                [("pubmed27n0001.xml.gz", "baseline"), ("pubmed27n1400.xml.gz", "update")],
            )
            mesh_xml = _write_gz(root / "desc2027.xml.gz", MESH_2027_XML)
            mesh_db = root / "mesh.db"
            result = mesh.ingest_mesh(mesh_xml, mesh_db, dictionary_version="2027")
            self.assertEqual(result["descriptors"], 1)


class TestEvaluationStatsAndCompare(unittest.TestCase):
    def test_ndcg_precision_and_deterministic_paired_bootstrap(self) -> None:
        judgments = {
            f"q{i}": {"1": "R", "2": "N", "3": "R", "4": "N"} for i in range(12)
        }
        baseline_rank = {f"q{i}": ["2", "4", "1", "3"] for i in range(12)}
        candidate_rank = {f"q{i}": ["1", "3", "2", "4"] for i in range(12)}
        base_eval = evaluation.evaluate_run(baseline_rank, judgments, mrr_cutoff=4, ndcg_cutoff=4)
        cand_eval = evaluation.evaluate_run(candidate_rank, judgments, mrr_cutoff=4, ndcg_cutoff=4)
        self.assertAlmostEqual(float(cand_eval["ndcg"]), 1.0)
        self.assertAlmostEqual(float(cand_eval["precision_at_mrr_cutoff"]), 0.5)
        self.assertLess(float(base_eval["ndcg"]), float(cand_eval["ndcg"]))

        cmp1 = evaluation.compare_runs(
            base_eval, cand_eval, metric="ndcg", n_resamples=500, seed=7
        )
        cmp2 = evaluation.compare_runs(
            base_eval, cand_eval, metric="ndcg", n_resamples=500, seed=7
        )
        self.assertEqual(cmp1, cmp2)
        self.assertTrue(cmp1["significant"])
        self.assertEqual(cmp1["wins"], 12)
        self.assertEqual(cmp1["losses"], 0)
        self.assertGreater(float(cmp1["delta"]), 0.0)


class TestDoctorBenchmarkAndApiServer(unittest.TestCase):
    def test_doctor_reports_healthy_and_missing_targets(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            base = _write_gz(root / "pubmed27n0001.xml.gz", SAMPLE_XML)
            store = snapshot_manager.SnapshotStore(root / "snaps")
            update_coordinator.run_ingestion(
                store, [base], update_starts={"27": 1400}, verify_md5=False
            )
            ok_report = doctor.run_doctor(store.root, verify_integrity=True)
            self.assertTrue(ok_report["ok"])
            self.assertEqual(ok_report["database"]["counts"]["docs"], 3)
            self.assertEqual(ok_report["database"]["counts"]["docs_meta"], 3)
            self.assertEqual(ok_report["database"]["counts"]["docs_fts_ar"], 1)
            self.assertTrue(ok_report["database"]["integrity"]["ok"])

            bad_report = doctor.run_doctor(root / "does_not_exist.db")
            self.assertFalse(bad_report["ok"])

    def test_benchmark_returns_structured_metrics(self) -> None:
        report = benchmark.run_benchmark(doc_count=60, query_iterations=3, limit=10)
        self.assertTrue(report["ok"])
        self.assertEqual(report["corpus"]["doc_count"], 60)
        self.assertEqual(report["corpus"]["docs_meta_rows"], 60)
        self.assertEqual(report["corpus"]["docs_fts_ar_rows"], 3)
        self.assertGreater(report["ingest"]["docs_per_sec"], 0.0)
        self.assertIn("p95_ms", report["queries"]["arabic"])
        self.assertGreater(report["queries"]["arabic"]["hits"], 0)

    def test_read_only_http_api_endpoints_and_guards(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            base = _write_gz(root / "pubmed27n0001.xml.gz", SAMPLE_XML)
            store = snapshot_manager.SnapshotStore(root / "snaps")
            update_coordinator.run_ingestion(
                store, [base], update_starts={"27": 1400}, verify_md5=False
            )
            server = api_server.create_server(store.root, host="127.0.0.1", port=0)
            host, port = server.server_address
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base_url = f"http://{host}:{port}"
            try:
                with urllib.request.urlopen(f"{base_url}/health") as resp:
                    self.assertEqual(resp.status, 200)
                    self.assertEqual(resp.headers.get("X-Content-Type-Options"), "nosniff")
                    self.assertEqual(resp.headers.get("Cache-Control"), "no-store")
                    self.assertEqual(json.loads(resp.read())["status"], "ok")

                with urllib.request.urlopen(
                    f"{base_url}/v1/search?q=insulin&year_from=2024&year_to=2026"
                ) as resp:
                    data = json.loads(resp.read())
                    self.assertEqual([r["pmid"] for r in data["results"]], ["101"])

                with urllib.request.urlopen(f"{base_url}/v1/docs/101") as resp:
                    doc = json.loads(resp.read())
                    self.assertEqual(doc["meta"]["journal"], "Lancet")

                req = urllib.request.Request(
                    f"{base_url}/v1/verify-evidence",
                    data=json.dumps(
                        {"pmid": "101", "quote": "Improved glycemic control."}
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req) as resp:
                    ev = json.loads(resp.read())
                    self.assertTrue(ev["quote_found"])

                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(f"{base_url}/v1/docs/999999")
                self.assertEqual(ctx.exception.code, 404)

                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(f"{base_url}/v1/search")
                self.assertEqual(ctx.exception.code, 400)

                oversize = urllib.request.Request(
                    f"{base_url}/v1/verify-evidence",
                    data=b"x" * (api_server.MAX_POST_BYTES + 1),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(oversize)
                self.assertEqual(ctx.exception.code, 413)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)

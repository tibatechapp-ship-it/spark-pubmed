"""Regression tests for the 2026-12-30 comprehensive audit remediations."""
from __future__ import annotations

import gzip
import importlib.util
import sqlite3
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from spark.api_server import _RateLimiter, create_server, is_loopback_host
from spark.doctor import _safe_count
from spark.eval_harness import load_cds_topics
from spark.ingest import ingest_file
from spark.mesh import ingest_mesh
from spark.run_capsule import create_capsule, verify_capsule
from spark.xml_guard import EntityDeclarationError

ENTITY_XML = (
    b'<?xml version="1.0"?>'
    b'<!DOCTYPE topics [<!ENTITY boom "expanded">]>'
    b'<topics><topic number="1"><summary>&boom;</summary></topic></topics>'
)


class Audit20261230Tests(unittest.TestCase):
    def test_book_document_rejection_counts_in_rejected_invalid(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            xml_gz = tmp / "books.xml.gz"
            bad_only_gz = tmp / "bad_book_only.xml.gz"
            db = tmp / "spark.db"
            with gzip.open(xml_gz, "wb") as handle:
                handle.write(
                    b'<?xml version="1.0"?><PubmedArticleSet>'
                    b"<PubmedArticle><MedlineCitation><PMID>100</PMID><Article>"
                    b"<ArticleTitle>Valid</ArticleTitle>"
                    b"<Abstract><AbstractText>Body.</AbstractText></Abstract>"
                    b"</Article></MedlineCitation></PubmedArticle>"
                    b"<PubmedBookArticle><Other>missing</Other></PubmedBookArticle>"
                    b"<PubmedArticle><MedlineCitation><PMID>BAD</PMID>"
                    b"<Article><ArticleTitle>x</ArticleTitle></Article>"
                    b"</MedlineCitation></PubmedArticle>"
                    b"</PubmedArticleSet>"
                )
            summary = ingest_file(xml_gz, db)
            self.assertEqual(summary["imported"], 1)
            self.assertEqual(summary["rejected_invalid"], 2)
            with sqlite3.connect(db) as conn:
                rows = conn.execute("SELECT reason FROM rejected_records").fetchall()
            self.assertEqual(len(rows), 2)
            with gzip.open(bad_only_gz, "wb") as handle:
                handle.write(
                    b'<?xml version="1.0"?><PubmedArticleSet>'
                    b"<PubmedBookArticle><Other>missing</Other></PubmedBookArticle>"
                    b"</PubmedArticleSet>"
                )
            with self.assertRaises(ValueError):
                ingest_file(bad_only_gz, db)

    def test_loopback_case_insensitive_and_rate_limiter_bounded(self) -> None:
        self.assertTrue(is_loopback_host("LOCALHOST"))
        self.assertTrue(is_loopback_host("LocalHost"))
        self.assertTrue(is_loopback_host("127.0.0.1"))
        self.assertFalse(is_loopback_host("0.0.0.0"))
        limiter = _RateLimiter(5)
        for idx in range(4500):
            limiter.allow(f"10.0.0.{idx}")
        self.assertLessEqual(len(limiter._hits), 4096)

    def test_api_server_non_ascii_token_returns_401_and_health_safe(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            xml_gz = tmp / "doc.xml.gz"
            db = tmp / "spark.db"
            with gzip.open(xml_gz, "wb") as handle:
                handle.write(
                    b'<?xml version="1.0"?><PubmedArticleSet>'
                    b"<PubmedArticle><MedlineCitation><PMID>1</PMID><Article>"
                    b"<ArticleTitle>Test</ArticleTitle>"
                    b"<Abstract><AbstractText>Body text.</AbstractText></Abstract>"
                    b"</Article></MedlineCitation></PubmedArticle></PubmedArticleSet>"
                )
            ingest_file(xml_gz, db)
            server = create_server(
                db,
                host="127.0.0.1",
                port=0,
                auth_token="secret-token",
            )
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5) as resp:
                    self.assertEqual(resp.status, 200)
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/v1/search?q=test",
                    headers={"Authorization": "Bearer \u00e9token"},
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(req, timeout=5)
                self.assertEqual(ctx.exception.code, 401)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)

    def test_mesh_natural_version_ordering(self) -> None:
        xml_body = (
            '<?xml version="1.0"?><DescriptorRecordSet>'
            "<DescriptorRecord><DescriptorUI>D006333</DescriptorUI>"
            "<DescriptorName><String>Heart Failure</String></DescriptorName>"
            "<ConceptList><Concept><TermList>"
            "<Term><String>Cardiac Failure</String></Term>"
            "</TermList></Concept></ConceptList></DescriptorRecord></DescriptorRecordSet>"
        )
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            mesh_xml = tmp / "mesh.xml"
            mesh_db = tmp / "mesh.db"
            mesh_xml.write_text(xml_body, encoding="utf-8")
            ingest_mesh(mesh_xml, mesh_db, dictionary_version="2026.9")
            result = ingest_mesh(mesh_xml, mesh_db, dictionary_version="2026.10")
            self.assertEqual(result["dictionary_version"], "2026.10")
            with self.assertRaises(ValueError):
                ingest_mesh(mesh_xml, mesh_db, dictionary_version="2026.9")

    def test_xml_guard_rejects_entity_declarations_in_topic_loaders(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "evil.xml"
            path.write_bytes(ENTITY_XML)
            with self.assertRaises(EntityDeclarationError):
                load_cds_topics(path)
            script = Path(__file__).resolve().parents[1] / "scripts" / "e0_common.py"
            spec = importlib.util.spec_from_file_location("e0_common_audit", script)
            assert spec is not None and spec.loader is not None
            module = importlib.util.module_from_spec(spec)
            scripts_dir = str(script.parent)
            if scripts_dir not in sys.path:
                sys.path.insert(0, scripts_dir)
            spec.loader.exec_module(module)
            with self.assertRaises(EntityDeclarationError):
                module.load_topics(path)

    def test_run_capsule_atomic_write_and_digest_verification(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            src = tmp / "data.txt"
            src.write_text("evidence", encoding="utf-8")
            cap = tmp / "capsule.json"
            create_capsule(cap, inputs=[src])
            leftovers = list(tmp.glob(".capsule-*.tmp"))
            self.assertEqual(leftovers, [])
            self.assertTrue(verify_capsule(cap)["valid"])
            cap.chmod(0o644)
            create_capsule(cap, inputs=[src])
            self.assertEqual(cap.stat().st_mode & 0o777, 0o644)
            tampered = cap.read_text(encoding="utf-8").replace("evidence", "tampered")
            src.write_text("tampered", encoding="utf-8")
            self.assertFalse(verify_capsule(cap)["valid"])
            self.assertTrue(len(tampered) > 0)

    def test_doctor_safe_count_rejects_non_allowlisted_table(self) -> None:
        with sqlite3.connect(":memory:") as conn:
            conn.execute("CREATE TABLE docs (id INTEGER)")
            conn.execute("CREATE TABLE arbitrary_table (id INTEGER)")
            tables = {"docs", "arbitrary_table"}
            self.assertEqual(_safe_count(conn, tables, "docs"), 0)
            self.assertIsNone(_safe_count(conn, tables, "arbitrary_table"))
            self.assertIsNone(_safe_count(conn, tables, "docs; DROP TABLE docs"))


if __name__ == "__main__":
    unittest.main()

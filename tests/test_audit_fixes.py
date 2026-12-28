"""Regression tests for the audit-verified hardening fixes.

Covers: PubMed ``DeleteCitation`` handling, the all-empty-records import
contract, the decompression cap, the MeSH-expansion FTS5 safety fallback,
cross-validated config limits and URL userinfo, evidence verification over
titles plus deletion status, capsule path escape rejection, and pre-connection
redirect/origin validation for the network modules.
"""
from __future__ import annotations

import gzip
import http.server
import json
import socket
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from spark.config import load_settings
from spark.fetch import _fetch_json
from spark.http_safe import (
    UnsafeRedirectError,
    _PinnedHTTPSConnection,
    assert_no_private_addresses,
    assert_trusted_https_url,
    safe_open,
)
from spark.ingest import ingest_file
from spark.mesh import expand_mesh_query, ingest_mesh
from spark.provenance import verify_evidence
from spark.retrieval import search
from spark.run_capsule import create_capsule, verify_capsule

ARTICLE_111 = b"""<PubmedArticle>
  <MedlineCitation><PMID>111</PMID><Article>
    <ArticleTitle>Aspirin cardiovascular outcomes trial</ArticleTitle>
    <Abstract><AbstractText>Aspirin reduced events.</AbstractText></Abstract>
  </Article></MedlineCitation>
</PubmedArticle>"""
ARTICLE_222 = b"""<PubmedArticle>
  <MedlineCitation><PMID>222</PMID><Article>
    <ArticleTitle>New statin meta-analysis</ArticleTitle>
    <Abstract><AbstractText>Statin benefit confirmed.</AbstractText></Abstract>
  </Article></MedlineCitation>
</PubmedArticle>"""
ARTICLE_333 = b"""<PubmedArticle>
  <MedlineCitation><PMID>333</PMID><Article>
    <ArticleTitle>Structured Trial</ArticleTitle>
    <Abstract><AbstractText>Double-blind RCT.</AbstractText></Abstract>
  </Article></MedlineCitation>
</PubmedArticle>"""
DELETE_111 = b"<DeleteCitation><PMID>111</PMID></DeleteCitation>"
SET_OPEN = b'<?xml version="1.0"?><PubmedArticleSet>'
SET_CLOSE = b"</PubmedArticleSet>"


def _seed(database: Path, article: bytes = ARTICLE_111) -> None:
    source = database.parent / "seed.xml"
    source.write_bytes(SET_OPEN + article + SET_CLOSE)
    ingest_file(source, database)


class TestDeleteCitationHandling(unittest.TestCase):
    def test_delete_only_file_succeeds_and_records_tombstone(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database)
            source = root / "deletes.xml"
            source.write_bytes(SET_OPEN + DELETE_111 + SET_CLOSE)
            result = ingest_file(source, database)
            self.assertEqual(
                result,
                {
                    "parsed": 0,
                    "imported": 0,
                    "skipped_empty": 0,
                    "skipped_deleted": 0,
                    "rejected_invalid": 0,
                    "deleted": 1,
                },
            )
            with sqlite3.connect(database) as connection:
                row = connection.execute(
                    "SELECT source_file FROM deletion_ledger WHERE pmid='111'"
                ).fetchone()
            self.assertEqual(row[0], "deletes.xml")

    def test_deleted_record_disappears_from_docs_fts_and_search(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database)
            source = root / "mixed.xml"
            source.write_bytes(SET_OPEN + ARTICLE_222 + DELETE_111 + SET_CLOSE)
            result = ingest_file(source, database)
            self.assertEqual(result["deleted"], 1)
            self.assertEqual(search(str(database), "Aspirin"), [])
            self.assertEqual(search(str(database), "statin")[0]["pmid"], "222")
            with sqlite3.connect(database) as connection:
                self.assertIsNone(
                    connection.execute("SELECT 1 FROM docs WHERE pmid='111'").fetchone()
                )
                self.assertIsNone(
                    connection.execute(
                        "SELECT 1 FROM docs_fts WHERE pmid='111'"
                    ).fetchone()
                )

    def test_delete_wins_over_article_order_within_the_same_update_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database)
            source = root / "same-file.xml"
            source.write_bytes(SET_OPEN + DELETE_111 + ARTICLE_111 + SET_CLOSE)
            result = ingest_file(source, database)
            self.assertEqual(result["deleted"], 1)
            self.assertEqual(search(str(database), "Aspirin"), [])
            with sqlite3.connect(database) as connection:
                self.assertIsNone(
                    connection.execute("SELECT 1 FROM docs WHERE pmid='111'").fetchone()
                )
                self.assertIsNone(
                    connection.execute("SELECT 1 FROM docs_fts WHERE pmid='111'").fetchone()
                )
                self.assertIsNotNone(
                    connection.execute(
                        "SELECT 1 FROM deletion_ledger WHERE pmid='111'"
                    ).fetchone()
                )

    def test_reimport_of_tombstoned_pmid_is_skipped_by_default(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database)
            delete_file = root / "deletes.xml"
            delete_file.write_bytes(SET_OPEN + DELETE_111 + SET_CLOSE)
            ingest_file(delete_file, database)
            old_baseline = root / "old-baseline.xml"
            old_baseline.write_bytes(SET_OPEN + ARTICLE_111 + SET_CLOSE)
            result = ingest_file(old_baseline, database)
            self.assertEqual(result["skipped_deleted"], 1)
            self.assertEqual(search(str(database), "Aspirin"), [])
            with sqlite3.connect(database) as connection:
                self.assertIsNotNone(
                    connection.execute(
                        "SELECT 1 FROM deletion_ledger WHERE pmid='111'"
                    ).fetchone()
                )

    def test_reimporting_a_deleted_pmid_reinstates_it(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database)
            delete_file = root / "deletes.xml"
            delete_file.write_bytes(SET_OPEN + DELETE_111 + SET_CLOSE)
            ingest_file(delete_file, database)
            reinstate = root / "reinstated.xml"
            reinstate.write_bytes(SET_OPEN + ARTICLE_111 + SET_CLOSE)
            ingest_file(reinstate, database, allow_reinstate=True)
            self.assertEqual(search(str(database), "Aspirin")[0]["pmid"], "111")
            with sqlite3.connect(database) as connection:
                self.assertIsNone(
                    connection.execute(
                        "SELECT 1 FROM deletion_ledger WHERE pmid='111'"
                    ).fetchone()
                )

    def test_uninitialized_database_still_rejects_true_empty_input(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "empty.xml"
            source.write_bytes(SET_OPEN + SET_CLOSE)
            with self.assertRaisesRegex(ValueError, "No PubMedArticle"):
                ingest_file(source, root / "index.db")


class TestAllEmptyRecordsContract(unittest.TestCase):
    def test_file_with_only_empty_records_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "all-empty.xml"
            source.write_bytes(
                SET_OPEN
                + b"<PubmedArticle><MedlineCitation><PMID>444</PMID><Article>"
                + b"<ArticleTitle></ArticleTitle><Abstract></Abstract>"
                + b"</Article></MedlineCitation></PubmedArticle>"
                + b"<PubmedArticle><MedlineCitation><PMID>555</PMID><Article>"
                + b"<ArticleTitle></ArticleTitle>"
                + b"</Article></MedlineCitation></PubmedArticle>"
                + SET_CLOSE
            )
            with self.assertRaisesRegex(ValueError, "lacked title and abstract"):
                ingest_file(source, root / "index.db")

    def test_partially_empty_file_still_imports_usable_records(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database)
            source = root / "partial.xml"
            source.write_bytes(
                SET_OPEN
                + b"<PubmedArticle><MedlineCitation><PMID>444</PMID><Article>"
                + b"<ArticleTitle></ArticleTitle><Abstract></Abstract>"
                + b"</Article></MedlineCitation></PubmedArticle>"
                + ARTICLE_222
                + SET_CLOSE
            )
            result = ingest_file(source, database)
            self.assertEqual(result["parsed"], 2)
            self.assertEqual(result["imported"], 1)
            self.assertEqual(result["skipped_empty"], 1)


class TestDecompressionCap(unittest.TestCase):
    def test_oversized_decompressed_stream_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "baseline.xml.gz"
            with gzip.open(source, "wb") as stream:
                stream.write(SET_OPEN + ARTICLE_111 + SET_CLOSE)
            with self.assertRaisesRegex(ValueError, "safety limit"):
                ingest_file(source, root / "index.db", max_decompressed_bytes=64)


class TestMeshExpandSafety(unittest.TestCase):
    def test_unmatched_term_falls_back_to_safe_expression(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database)
            mesh_source = root / "desc.xml"
            mesh_source.write_bytes(
                b'<?xml version="1.0"?><DescriptorRecordSet><DescriptorRecord>'
                b"<DescriptorUI>D001168</DescriptorUI>"
                b"<DescriptorName><String>Aspirin</String></DescriptorName>"
                b"<ConceptList><Concept><TermList><Term>"
                b"<String>Acetylsalicylic Acid</String>"
                b"</Term></TermList></Concept></ConceptList>"
                b"</DescriptorRecord></DescriptorRecordSet>"
            )
            ingest_mesh(mesh_source, database)
            results = search(str(database), 'hello " OR NOT', 10, mesh_expand=True)
            self.assertIsInstance(results, list)

    def test_matched_term_expansion_is_fully_quoted(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database)
            mesh_source = root / "desc.xml"
            mesh_source.write_bytes(
                b'<?xml version="1.0"?><DescriptorRecordSet><DescriptorRecord>'
                b"<DescriptorUI>D001168</DescriptorUI>"
                b"<DescriptorName><String>Aspirin</String></DescriptorName>"
                b"<ConceptList><Concept><TermList><Term>"
                b"<String>Acetylsalicylic Acid</String>"
                b"</Term></TermList></Concept></ConceptList>"
                b"</DescriptorRecord></DescriptorRecordSet>"
            )
            ingest_mesh(mesh_source, database)
            expression = expand_mesh_query(database, "Aspirin")
            self.assertEqual(expression, '("Aspirin" OR "Acetylsalicylic Acid")')
            results = search(str(database), "aspirin", 10, mesh_expand=True)
            self.assertEqual(results[0]["pmid"], "111")


class TestConfigCrossValidation(unittest.TestCase):
    def test_default_limit_above_max_limit_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "must not exceed"):
            load_settings(
                {
                    "SPARK_DEFAULT_SEARCH_LIMIT": "5000",
                    "SPARK_MAX_SEARCH_LIMIT": "10",
                }
            )

    def test_userinfo_in_https_urls_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "user information"):
            load_settings(
                {"SPARK_MCP_REGISTRY_BASE": "https://user:pass@example.com"}
            )
        with self.assertRaisesRegex(ValueError, "user information"):
            load_settings({"SPARK_PUBMED_BASE": "https://user@eutils.example.com"})


class TestEvidenceFieldAndDeletion(unittest.TestCase):
    def test_title_quotes_verify_with_field_selector(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database, ARTICLE_333)
            evidence = verify_evidence(
                database, "333", "Structured Trial", field="title"
            )
            self.assertTrue(evidence["quote_found"])
            self.assertEqual(evidence["match_field"], "title")
            evidence_any = verify_evidence(database, "333", "Double-blind RCT.", field="any")
            self.assertEqual(evidence_any["match_field"], "abstract")
            self.assertFalse(evidence_any["is_deleted"])

    def test_default_field_keeps_backward_compatible_abstract_behavior(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database, ARTICLE_333)
            evidence = verify_evidence(database, "333", "Structured Trial")
            self.assertFalse(evidence["quote_found"])
            with self.assertRaisesRegex(ValueError, "field must be one of"):
                verify_evidence(database, "333", "Structured Trial", field="journal")

    def test_deletion_ledger_is_reported_when_present(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database, ARTICLE_333)
            with sqlite3.connect(database) as connection:
                connection.execute(
                    "INSERT INTO deletion_ledger VALUES ('333', 'x.xml', 'now')"
                )
            evidence = verify_evidence(database, "333", "Structured Trial")
            self.assertTrue(evidence["is_deleted"])


    def test_deleted_missing_record_still_reports_its_tombstone(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = root / "index.db"
            _seed(database)
            delete_file = root / "deletes.xml"
            delete_file.write_bytes(SET_OPEN + DELETE_111 + SET_CLOSE)
            ingest_file(delete_file, database)
            evidence = verify_evidence(database, "111", "Aspirin")
            self.assertFalse(evidence["document_found"])
            self.assertFalse(evidence["quote_found"])
            self.assertTrue(evidence["is_deleted"])


class TestCapsulePathEscapes(unittest.TestCase):
    def test_parent_path_is_rejected_by_default_and_allowed_explicitly(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            outside = root / "outside.txt"
            outside.write_bytes(b"outside")
            manifest = root / "capsule" / "capsule.json"
            create_capsule(manifest, inputs=[outside])
            result = verify_capsule(manifest)
            self.assertFalse(result["valid"])
            self.assertIn(
                "path_escape", {item["status"] for item in result["issues"]}
            )
            self.assertTrue(
                verify_capsule(manifest, allow_outside_paths=True)["valid"]
            )

    def test_absolute_escape_is_rejected_without_touching_the_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.xml"
            source.write_bytes(b"source")
            manifest = root / "capsule.json"
            create_capsule(manifest, inputs=[source])
            payload = json.loads(manifest.read_text(encoding="utf-8"))
            payload["sources"][0]["path"] = "/etc/hosts"
            manifest.write_text(json.dumps(payload), encoding="utf-8")
            result = verify_capsule(manifest)
            self.assertFalse(result["valid"])
            self.assertIn(
                "path_escape", {item["status"] for item in result["issues"]}
            )


class _RedirectSource(http.server.BaseHTTPRequestHandler):
    target: str = ""

    def do_GET(self) -> None:  # noqa: N802
        self.send_response(302)
        self.send_header("Location", self.target)
        self.end_headers()

    def log_message(self, *args) -> None:
        return


class _RecordingTarget(http.server.BaseHTTPRequestHandler):
    hits: list[str] = []

    def do_GET(self) -> None:  # noqa: N802
        type(self).hits.append(self.path)
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"ok": true}')

    def log_message(self, *args) -> None:
        return


class TestPreConnectionRedirectValidation(unittest.TestCase):
    """A cross-origin 302 must be refused before the target is contacted."""

    def test_cross_origin_redirect_is_refused_before_contacting_target(self) -> None:
        with tempfile.TemporaryDirectory():
            source_server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RedirectSource)
            target_server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RecordingTarget)
            _RecordingTarget.hits = []
            source_port = source_server.server_address[1]
            target_port = target_server.server_address[1]
            _RedirectSource.target = f"http://localhost:{target_port}/stolen"
            threads = [
                threading.Thread(target=server.serve_forever, daemon=True)
                for server in (source_server, target_server)
            ]
            for thread in threads:
                thread.start()
            try:
                url = f"http://127.0.0.1:{source_port}/esearch.fcgi?api_key=SECRET&db=pubmed"
                with self.assertRaises(UnsafeRedirectError):
                    with safe_open(
                        url,
                        trusted_host="127.0.0.1",
                        timeout=5,
                        allow_http=True,
                        allow_private_addresses=True,
                    ) as response:
                        response.read()
                self.assertEqual(_RecordingTarget.hits, [])
            finally:
                source_server.shutdown()
                target_server.shutdown()
                source_server.server_close()
                target_server.server_close()

    def test_fetch_and_registry_refuse_non_https_targets_before_connecting(self) -> None:
        with self.assertRaises(UnsafeRedirectError):
            _fetch_json(
                "http://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi",
                timeout=1,
                trusted_host="eutils.ncbi.nlm.nih.gov",
            )
        from spark.mcp_registry import _fetch_json as mcp_fetch_json

        with self.assertRaises(UnsafeRedirectError):
            mcp_fetch_json(
                "http://registry.modelcontextprotocol.io/v0.1/servers",
                timeout=1,
                trusted_host="registry.modelcontextprotocol.io",
            )

    def test_url_validation_rejects_userinfo_and_foreign_hosts(self) -> None:
        with self.assertRaises(UnsafeRedirectError):
            assert_trusted_https_url(
                "https://user:pass@eutils.ncbi.nlm.nih.gov/entrez/eutils",
                "eutils.ncbi.nlm.nih.gov",
            )
        with self.assertRaises(UnsafeRedirectError):
            assert_trusted_https_url(
                "https://attacker.example.com/hit", "eutils.ncbi.nlm.nih.gov"
            )
        parsed = assert_trusted_https_url(
            "https://eutils.ncbi.nlm.nih.gov/entrez/eutils",
            "eutils.ncbi.nlm.nih.gov",
        )
        self.assertEqual(parsed.hostname, "eutils.ncbi.nlm.nih.gov")

    def test_private_address_resolution_fails_closed(self) -> None:
        for address in ("10.0.0.5", "127.0.0.1", "169.254.169.254", "::1"):
            with self.subTest(address=address):
                with patch(
                    "spark.http_safe.socket.getaddrinfo",
                    return_value=[
                        (socket.AF_INET, None, socket.SOCK_STREAM, "", (address, 0))
                    ],
                ):
                    with self.assertRaises(UnsafeRedirectError):
                        assert_no_private_addresses("example.com")

    def test_public_address_resolution_passes(self) -> None:
        with patch(
            "spark.http_safe.socket.getaddrinfo",
            return_value=[
                (socket.AF_INET, None, socket.SOCK_STREAM, "", ("93.184.216.34", 0))
            ],
        ):
            assert_no_private_addresses("example.com")


class TestDnsPinning(unittest.TestCase):
    def test_https_socket_connects_to_validated_ip_and_keeps_tls_hostname(self) -> None:
        class FakeSocket:
            connected = None

            def settimeout(self, value):
                self.timeout = value

            def connect(self, address):
                self.connected = address

            def close(self):
                pass

        class FakeContext:
            server_hostname = None

            def wrap_socket(self, sock, *, server_hostname):
                self.server_hostname = server_hostname
                return sock

        fake_socket = FakeSocket()
        context = FakeContext()
        connection = _PinnedHTTPSConnection(
            "eutils.ncbi.nlm.nih.gov",
            443,
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, ("93.184.216.34", 443)),
            3,
        )
        connection._context = context
        with patch("spark.http_safe.socket.socket", return_value=fake_socket):
            connection.connect()
        self.assertEqual(fake_socket.connected, ("93.184.216.34", 443))
        self.assertEqual(context.server_hostname, "eutils.ncbi.nlm.nih.gov")
        connection.close()

    def test_dns_is_resolved_once_and_pinned_address_is_passed_to_transport(self) -> None:
        class FakeResponse:
            status = 200
            headers = {}

            def read(self, amount=-1):
                return b"ok"

            def close(self):
                pass

        class FakeConnection:

            def request(self, method, target, headers):
                self.requested = (method, target)

            def getresponse(self):
                return FakeResponse()

            def close(self):
                pass

        with patch(
            "spark.http_safe.socket.getaddrinfo",
            return_value=[(
                socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "",
                ("93.184.216.34", 443),
            )],
        ) as resolver, patch(
            "spark.http_safe._PinnedHTTPSConnection",
            return_value=FakeConnection(),
        ) as transport:
            with safe_open(
                "https://eutils.ncbi.nlm.nih.gov/entrez/eutils",
                trusted_host="eutils.ncbi.nlm.nih.gov",
                timeout=2,
            ) as response:
                self.assertEqual(response.read(), b"ok")
        self.assertEqual(resolver.call_count, 1)
        self.assertEqual(transport.call_args.args[2][3][0], "93.184.216.34")


if __name__ == "__main__":
    unittest.main()

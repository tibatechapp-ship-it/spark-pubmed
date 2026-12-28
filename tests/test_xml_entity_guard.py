"""Entity-expansion prolog guard: entry points, limits and failure modes.

Every XML ingestion entry point — plain files, GZIP, ``open_xml``, the legacy
``ingest_file`` chain, caller-supplied coordinator streams and the MeSH
opener — must fail closed on hostile prologs, oversized prologs and truncated
input, while byte-preserving legitimate NLM documents.
"""
from __future__ import annotations

import gzip
import io
import sqlite3
import tempfile
import unittest
import unittest.mock
from pathlib import Path

from spark import ingest, mesh, update_coordinator
from spark.xml_guard import (
    MAX_PROLOG_BYTES,
    EntityDeclarationError,
    guard,
)

NLM_DOCTYPE = (
    b'<?xml version="1.0"?>\n'
    b'<!DOCTYPE PubmedArticleSet PUBLIC "-//NLM//DTD PubMedArticle//EN" '
    b'"https://dtd.nlm.nih.gov/ncbi/pubmed/out/pubmed_250101.dtd">\n'
    b'<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>123</PMID>'
    b"<Article><ArticleTitle>Heart failure treatment</ArticleTitle>"
    b"<Abstract><AbstractText>Patients received medical treatment.</AbstractText>"
    b"</Abstract></Article></MedlineCitation></PubmedArticle></PubmedArticleSet>"
)

GENERAL_ENTITY_BOMB = (
    b'<?xml version="1.0"?>\n'
    b"<!DOCTYPE PubmedArticleSet [\n"
    b'<!ENTITY a "xxxxxxxxxx">\n'
    b'<!ENTITY b "&a;&a;&a;&a;&a;&a;&a;&a;&a;&a;">\n'
    b'<!ENTITY c "&b;&b;&b;&b;&b;&b;&b;&b;&b;&b;">\n'
    b"]>\n"
    b"<PubmedArticleSet><PubmedArticle><MedlineCitation>"
    b"<PMID>1</PMID><Article><ArticleTitle>&c;</ArticleTitle></Article>"
    b"</MedlineCitation></PubmedArticle></PubmedArticleSet>"
)

PARAM_ENTITY_BOMB = (
    b"<!DOCTYPE PubmedArticleSet [<!ENTITY % p \"xx\"><!ENTITY % q \"%p;%p;\">]>"
    b"<PubmedArticleSet/>"
)

OVERSIZED_PROLOG = (
    b"<!--" + b"x" * (MAX_PROLOG_BYTES + 1024) + b"--><PubmedArticleSet/>"
)


class TestPrologGuardStream(unittest.TestCase):
    def test_bytes_are_preserved_exactly(self) -> None:
        stream = guard(io.BytesIO(NLM_DOCTYPE))
        self.assertEqual(stream.read(), NLM_DOCTYPE)

    def test_small_reads_are_preserved(self) -> None:
        stream = guard(io.BytesIO(NLM_DOCTYPE))
        chunks: list[bytes] = []
        while chunk := stream.read(7):
            chunks.append(chunk)
        self.assertEqual(b"".join(chunks), NLM_DOCTYPE)

    def test_varied_read_sizes_are_preserved(self) -> None:
        for size in (1, 3, 17, 64, 1023, 64 * 1024, MAX_PROLOG_BYTES):
            stream = guard(io.BytesIO(NLM_DOCTYPE))
            out = b""
            while chunk := stream.read(size):
                out += chunk
            self.assertEqual(out, NLM_DOCTYPE, f"size={size}")

    def test_entity_declarations_are_rejected(self) -> None:
        for payload in (GENERAL_ENTITY_BOMB, PARAM_ENTITY_BOMB):
            with self.assertRaises(EntityDeclarationError):
                guard(io.BytesIO(payload)).read()

    def test_oversized_prolog_fails_closed_even_when_root_shares_the_chunk(
        self,
    ) -> None:
        """The root element lands inside the same 64 KiB read chunk that
        pushes the buffer past the cap; the cap must still fire (the
        off-by-one regression of a check placed before the append)."""
        with self.assertRaises(EntityDeclarationError):
            guard(io.BytesIO(OVERSIZED_PROLOG)).read()

    def test_oversized_prolog_fails_closed_for_exact_cap_plus_one(self) -> None:
        payload = b"<!--" + b"x" * MAX_PROLOG_BYTES + b"--><PubmedArticleSet/>"
        with self.assertRaises(EntityDeclarationError):
            guard(io.BytesIO(payload)).read()

    def test_custom_cap_is_honoured(self) -> None:
        payload = b"<!--" + b"x" * 5000 + b"--><PubmedArticleSet/>"
        with self.assertRaises(EntityDeclarationError):
            guard(io.BytesIO(payload), max_prolog_bytes=4096).read()

    def test_truncated_prolog_fails_closed(self) -> None:
        # Cut strictly inside the DOCTYPE, before the root element starts:
        # the guard owns the prolog and must refuse unresolvable truncation.
        truncated = NLM_DOCTYPE[:100]
        assert b"<PubmedArticleSet>" not in truncated
        with self.assertRaises(EntityDeclarationError):
            guard(io.BytesIO(truncated)).read()

    def test_truncated_dtd_subset_fails_closed(self) -> None:
        payload = (
            b'<?xml version="1.0"?>\n<!DOCTYPE PubmedArticleSet [<!ENTITY a "x">'
            b"\n<PubmedArticleSet/>"
        )
        with self.assertRaises(EntityDeclarationError):
            guard(io.BytesIO(payload)).read()

    def test_utf16_bom_is_supported_and_still_guarded(self) -> None:
        clean = NLM_DOCTYPE.decode().encode("utf-16")
        self.assertEqual(guard(io.BytesIO(clean)).read(), clean)
        with self.assertRaises(EntityDeclarationError):
            guard(io.BytesIO(GENERAL_ENTITY_BOMB.decode().encode("utf-16"))).read()


class TestIngestionEntryPoints(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def _assert_ingest_rejects(
        self,
        payload: bytes,
        *,
        exceptions: tuple[type[Exception], ...] = (ValueError,),
    ) -> None:
        plain = self.root / "hostile.xml"
        plain.write_bytes(payload)
        packed = self.root / "hostile.xml.gz"
        with gzip.open(packed, "wb") as stream:
            stream.write(payload)
        for source in (plain, packed):
            with self.assertRaises(exceptions):
                ingest.ingest_file(source, self.root / "index.db")
            self.assertFalse(
                (self.root / "index.db").exists() and sqlite3.connect(
                    self.root / "index.db"
                ).execute("SELECT COUNT(*) FROM docs").fetchone()[0] > 0,
                "a hostile file must not leave imported documents behind",
            )

    def test_ingest_rejects_entity_bombs_plain_and_gzip(self) -> None:
        self._assert_ingest_rejects(GENERAL_ENTITY_BOMB)

    def test_ingest_rejects_parameter_entity_bombs_plain_and_gzip(self) -> None:
        self._assert_ingest_rejects(PARAM_ENTITY_BOMB)

    def test_ingest_rejects_oversized_prolog_plain_and_gzip(self) -> None:
        self._assert_ingest_rejects(OVERSIZED_PROLOG)

    def test_ingest_rejects_truncated_prolog_plain_and_gzip(self) -> None:
        self._assert_ingest_rejects(NLM_DOCTYPE[:100])

    def test_ingest_rejects_truncated_documents(self) -> None:
        """A file cut mid-document has a clean prolog; the guard passes it
        and the parser rejects the truncation. Either way nothing is
        ingested, which is what this test pins."""
        import xml.etree.ElementTree as ET

        self._assert_ingest_rejects(
            NLM_DOCTYPE[: len(NLM_DOCTYPE) // 2],
            exceptions=(ValueError, ET.ParseError),
        )

    def test_public_nlm_doctype_still_ingests_plain_and_gzip(self) -> None:
        plain = self.root / "baseline.xml"
        plain.write_bytes(NLM_DOCTYPE)
        packed = self.root / "baseline.xml.gz"
        with gzip.open(packed, "wb") as stream:
            stream.write(NLM_DOCTYPE)
        for source in (plain, packed):
            report = ingest.ingest_file(source, self.root / "index.db")
            self.assertEqual(report["imported"], 1, f"source={source.name}")

    def test_open_xml_returns_guarded_bytes_unchanged(self) -> None:
        source = self.root / "baseline.xml"
        source.write_bytes(NLM_DOCTYPE)
        with ingest.open_xml(source, max_decompressed_bytes=None) as opened:
            self.assertEqual(opened.read(), NLM_DOCTYPE)
        packed = self.root / "baseline.xml.gz"
        with gzip.open(packed, "wb") as stream:
            stream.write(NLM_DOCTYPE)
        with ingest.open_xml(packed, max_decompressed_bytes=None) as opened:
            self.assertEqual(opened.read(), NLM_DOCTYPE)

    def test_open_xml_rejects_entity_bombs(self) -> None:
        source = self.root / "hostile.xml"
        source.write_bytes(GENERAL_ENTITY_BOMB)
        with self.assertRaises(EntityDeclarationError):
            with ingest.open_xml(source, max_decompressed_bytes=None) as opened:
                opened.read()
        packed = self.root / "hostile.xml.gz"
        with gzip.open(packed, "wb") as stream:
            stream.write(GENERAL_ENTITY_BOMB)
        with self.assertRaises(EntityDeclarationError):
            with ingest.open_xml(packed, max_decompressed_bytes=None) as opened:
                opened.read()

    def test_caller_supplied_stream_is_guarded_in_ingest_path(self) -> None:
        """iter_pubmed_stream's caller-stream branch must not bypass the
        guard even when the caller already capped decompression."""
        raw = io.BytesIO(GENERAL_ENTITY_BOMB)
        with self.assertRaises(EntityDeclarationError):
            list(ingest.iter_pubmed_stream("unused.xml", stream=raw))

    def test_caller_supplied_stream_is_guarded_in_coordinator(self) -> None:
        raw = io.BytesIO(GENERAL_ENTITY_BOMB)
        with self.assertRaises(EntityDeclarationError):
            list(
                update_coordinator.iter_pubmed_events("unused.xml", stream=raw)
            )

    def test_malformed_xml_after_clean_prolog_still_reaches_the_parser(
        self,
    ) -> None:
        """The guard only owns the prolog; parser errors must surface as
        ParseError from ET, not be masked by the guard."""
        payload = (
            b'<?xml version="1.0"?>\n<PubmedArticleSet><PubmedArticle>'
            b"<broken>"
        )
        import xml.etree.ElementTree as ET

        with self.assertRaises(ET.ParseError):
            list(ingest.iter_pubmed_stream("malformed.xml", stream=io.BytesIO(payload)))

    def test_mesh_opener_rejects_entity_bombs(self) -> None:
        source = self.root / "hostile_mesh.xml"
        source.write_bytes(
            b'<?xml version="1.0"?>'
            b'<!DOCTYPE DescriptorRecordSet [<!ENTITY a "x">]>'
            b"<DescriptorRecordSet/>"
        )
        with self.assertRaises(EntityDeclarationError):
            list(mesh.iter_descriptors(source))


if __name__ == "__main__":
    unittest.main()

"""Entity-expansion (billion laughs) defences for every XML entry point."""
from __future__ import annotations

import gzip
import io
import tempfile
import unittest
from pathlib import Path

from spark import mesh, update_coordinator
from spark.ingest import ingest_file, open_xml
from spark.xml_guard import MAX_PROLOG_BYTES, EntityDeclarationError, guard

HOSTILE = (
    b'<?xml version="1.0"?>\n'
    b'<!DOCTYPE PubmedArticleSet [\n'
    b'<!ENTITY a "xxxxxxxxxx">\n'
    b'<!ENTITY b "&a;&a;&a;&a;&a;&a;&a;&a;&a;&a;">\n'
    b'<!ENTITY c "&b;&b;&b;&b;&b;&b;&b;&b;&b;&b;">\n'
    b']>\n'
    b'<PubmedArticleSet><PubmedArticle><MedlineCitation>'
    b'<PMID>1</PMID><Article><ArticleTitle>&c;</ArticleTitle></Article>'
    b'</MedlineCitation></PubmedArticle></PubmedArticleSet>'
)

PARAM_ENTITY = (
    b'<!DOCTYPE PubmedArticleSet [<!ENTITY % p "xx"><!ENTITY % q "%p;%p;">]>'
    b'<PubmedArticleSet/>'
)

NLM_DOCTYPE = (
    b'<?xml version="1.0"?>\n'
    b'<!DOCTYPE PubmedArticleSet PUBLIC "-//NLM//DTD PubMedArticle//EN" '
    b'"https://dtd.nlm.nih.gov/ncbi/pubmed/out/pubmed_250101.dtd">\n'
    b'<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>123</PMID>'
    b'<Article><ArticleTitle>Heart failure treatment</ArticleTitle>'
    b'<Abstract><AbstractText>Patients received medical treatment.</AbstractText>'
    b'</Abstract></Article></MedlineCitation></PubmedArticle></PubmedArticleSet>'
)


class TestPrologGuardStream(unittest.TestCase):
    def test_bytes_are_preserved_exactly(self) -> None:
        self.assertEqual(guard(io.BytesIO(NLM_DOCTYPE)).read(), NLM_DOCTYPE)

    def test_small_reads_are_preserved(self) -> None:
        stream = guard(io.BytesIO(NLM_DOCTYPE))
        chunks = []
        while True:
            chunk = stream.read(1)
            if not chunk:
                break
            chunks.append(chunk)
        self.assertEqual(b"".join(chunks), NLM_DOCTYPE)

    def test_entity_declarations_are_rejected(self) -> None:
        for payload in (HOSTILE, PARAM_ENTITY):
            with self.assertRaises(EntityDeclarationError):
                guard(io.BytesIO(payload)).read()

    def test_oversized_prolog_fails_closed(self) -> None:
        padding = b"<!--" + b"x" * (MAX_PROLOG_BYTES + 1024) + b"--><PubmedArticleSet/>"
        with self.assertRaises(EntityDeclarationError):
            guard(io.BytesIO(padding)).read()

    def test_utf16_bom_is_supported_and_still_guarded(self) -> None:
        clean = NLM_DOCTYPE.decode().encode("utf-16")
        self.assertEqual(guard(io.BytesIO(clean)).read(), clean)
        with self.assertRaises(EntityDeclarationError):
            guard(io.BytesIO(HOSTILE.decode().encode("utf-16"))).read()


class TestIngestionEntryPoints(unittest.TestCase):
    def test_ingest_rejects_entity_bombs_plain_and_gzip(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            plain = root / "hostile.xml"
            plain.write_bytes(HOSTILE)
            packed = root / "hostile.xml.gz"
            with gzip.open(packed, "wb") as stream:
                stream.write(HOSTILE)
            for source in (plain, packed):
                with self.assertRaises(ValueError):
                    ingest_file(source, root / "index.db")

    def test_public_nlm_doctype_still_ingests(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "baseline.xml"
            source.write_bytes(NLM_DOCTYPE)
            self.assertEqual(ingest_file(source, root / "index.db")["imported"], 1)

    def test_open_xml_returns_guarded_bytes_unchanged(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "baseline.xml.gz"
            with gzip.open(source, "wb") as stream:
                stream.write(NLM_DOCTYPE)
            with open_xml(source, None) as stream:
                self.assertEqual(stream.read(), NLM_DOCTYPE)
            hostile = root / "hostile.xml.gz"
            with gzip.open(hostile, "wb") as stream:
                stream.write(HOSTILE)
            with open_xml(hostile, None) as stream:
                with self.assertRaises(EntityDeclarationError):
                    stream.read()

    def test_coordinator_stream_paths_are_guarded(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "hostile.xml"
            source.write_bytes(HOSTILE)
            with self.assertRaises(EntityDeclarationError):
                list(update_coordinator.iter_pubmed_events(source))
            with source.open("rb") as stream:
                with self.assertRaises(EntityDeclarationError):
                    list(update_coordinator.iter_pubmed_events(source, stream=stream))

    def test_mesh_ingestion_is_guarded(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "desc.xml"
            source.write_bytes(HOSTILE.replace(b"PubmedArticleSet", b"DescriptorRecordSet"))
            with self.assertRaises(EntityDeclarationError):
                list(mesh.iter_descriptors(source))


if __name__ == "__main__":
    unittest.main()

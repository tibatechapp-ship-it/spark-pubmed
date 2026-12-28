"""Regression tests for batch-2 hardening, normalization, and 2027 readiness."""
from __future__ import annotations

import gzip
import sqlite3
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

from spark import ingest, rerank, semantic, source_manifest, update_coordinator


def _write_gz(path: Path, body: str) -> Path:
    with gzip.open(path, "wb") as handle:
        handle.write(body.encode("utf-8"))
    return path


class TestBatch2DeduplicationAndIdentifiers(unittest.TestCase):
    def test_single_handle_helpers_are_shared(self) -> None:
        self.assertIs(update_coordinator._HashingReader, ingest._HashingReader)
        self.assertIs(update_coordinator._stat_identity, ingest._stat_identity)

    def test_doi_and_pmcid_normalization(self) -> None:
        self.assertEqual(ingest._normalize_doi("10.1/test"), "10.1/test")
        self.assertEqual(ingest._normalize_doi(" 10.1056/NEJMoa2400001 "), "10.1056/NEJMoa2400001")
        self.assertEqual(ingest._normalize_doi("NOT_A_VALID_DOI!!!"), "")
        self.assertEqual(ingest._normalize_pmcid("12345"), "PMC12345")
        self.assertEqual(ingest._normalize_pmcid("pmc99"), "PMC99")
        self.assertEqual(ingest._normalize_pmcid("invalid-pmc"), "")

    def test_ingest_sanitizes_invalid_doi_and_normalizes_pmcid(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            xml = _write_gz(
                root / "pubmed26n0001.xml.gz",
                "<PubmedArticleSet>"
                "<PubmedArticle><MedlineCitation IndexingMethod=\"NotIndexed\">"
                "<PMID>42</PMID><Article><ArticleTitle>Trial</ArticleTitle>"
                "<Abstract><AbstractText>Body.</AbstractText></Abstract>"
                "</Article></MedlineCitation>"
                "<PubmedData><ArticleIdList>"
                "<ArticleId IdType=\"doi\">NOT_A_VALID_DOI!!!</ArticleId>"
                "<ArticleId IdType=\"pmc\">12345</ArticleId>"
                "</ArticleIdList></PubmedData></PubmedArticle>"
                "</PubmedArticleSet>",
            )
            db = root / "index.db"
            ingest.ingest_file(xml, db)
            conn = sqlite3.connect(db)
            try:
                doi, pmcid = conn.execute("SELECT doi, pmcid FROM docs WHERE pmid='42'").fetchone()
            finally:
                conn.close()
            self.assertEqual(doi, "")
            self.assertEqual(pmcid, "PMC12345")


class TestPubmed2027Readiness(unittest.TestCase):
    def test_manifest_supports_2027_baseline_and_configured_update_boundary(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            baseline = _write_gz(root / "pubmed27n0001.xml.gz", "<PubmedArticleSet/>")
            update = _write_gz(root / "pubmed27n1400.xml.gz", "<PubmedArticleSet/>")
            manifest = source_manifest.build_source_manifest(
                [update, baseline],
                update_starts={"26": 1335, "27": 1400},
                verify_md5=False,
            )
            self.assertEqual(manifest.rejected, ())
            self.assertEqual([item.kind for item in manifest.files], ["baseline", "update"])
            self.assertEqual([item.release for item in manifest.files], ["27", "27"])


class TestBoundedModelCaches(unittest.TestCase):
    def test_semantic_cache_is_bounded_lru(self) -> None:
        semantic.clear_model_cache()
        fake = types.ModuleType("sentence_transformers")
        created: list[str] = []

        class FakeEncoder:
            def __init__(self, path: str, **_: object) -> None:
                created.append(path)

            def encode(self, texts: list[str], **_: object) -> list[list[float]]:
                return [[1.0] for _ in texts]

        fake.SentenceTransformer = FakeEncoder  # type: ignore[attr-defined]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            models = [root / f"m{i}" for i in range(3)]
            for m in models:
                m.mkdir()
            with mock.patch.dict(sys.modules, {"sentence_transformers": fake}):
                for m in models:
                    semantic.encode_texts(m, ["query"])
                self.assertEqual(len(semantic._MODEL_CACHE), semantic.MAX_CACHED_MODELS)
                self.assertNotIn((str(models[0].resolve()), "cpu"), semantic._MODEL_CACHE)
                self.assertEqual(len(created), 3)
        semantic.clear_model_cache()

    def test_rerank_cache_is_bounded_and_honors_device(self) -> None:
        rerank.clear_reranker_cache()
        fake = types.ModuleType("sentence_transformers")
        devices: list[str] = []

        class FakeCross:
            def __init__(self, path: str, device: str = "cpu", **_: object) -> None:
                devices.append(device)

            def predict(self, pairs: list[tuple[str, str]], **_: object) -> list[float]:
                return [float(i) for i in range(len(pairs))]

        fake.CrossEncoder = FakeCross  # type: ignore[attr-defined]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            models = [root / f"r{i}" for i in range(3)]
            for m in models:
                m.mkdir()
            with mock.patch.dict(sys.modules, {"sentence_transformers": fake}):
                for m in models:
                    rerank.rerank(m, "q", ["a", "b"], top_k=2, device="cpu")
                self.assertEqual(len(rerank._MODEL_CACHE), rerank.MAX_CACHED_MODELS)
                self.assertEqual(devices, ["cpu", "cpu", "cpu"])
        rerank.clear_reranker_cache()

"""Runtime contract tests for the optional FAISS CPU adapter."""
from __future__ import annotations

import json
import tempfile
import unittest
from importlib.util import find_spec
from pathlib import Path

from spark.vector_index import FaissCosineIndex

FAISS_AVAILABLE = find_spec("faiss") is not None
MODEL = "stub-encoder/v1"
CORPUS = "a" * 64


@unittest.skipUnless(FAISS_AVAILABLE, "install SPARK's optional vector extra")
class TestFaissVectorIndex(unittest.TestCase):
    def test_exact_cosine_search_and_roundtrip(self) -> None:
        vectors = [[1.0, 0.0], [0.0, 1.0], [0.7, 0.7]]
        index = FaissCosineIndex.build(vectors, ["a", "b", "c"])
        results = index.search([0.95, 0.05], limit=2)
        self.assertEqual(results[0][0], "a")
        self.assertGreater(results[0][1], results[1][1])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "vectors.faiss"
            index.save(path, embedding_model=MODEL, corpus_sha256=CORPUS)
            restored = FaissCosineIndex.load(
                path, expect_embedding_model=MODEL, expect_corpus_sha256=CORPUS
            )
            self.assertEqual(restored.search([0.95, 0.05], limit=1)[0][0], "a")

    def test_invalid_vectors_are_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "zero vectors"):
            FaissCosineIndex.build([[0.0, 0.0]], ["zero"])
        with self.assertRaisesRegex(ValueError, "unique"):
            FaissCosineIndex.build([[1.0, 0.0], [0.0, 1.0]], ["dup", "dup"])

    def test_same_count_stale_sidecar_is_rejected_by_generation_hash(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "vectors.faiss"
            index = FaissCosineIndex.build(
                [[1.0, 0.0], [0.0, 1.0], [0.7, 0.7]], ["a", "b", "c"]
            )
            index.save(path, embedding_model=MODEL, corpus_sha256=CORPUS)
            manifest_path = path.with_suffix(path.suffix + ".manifest.json")
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            ids_path = (
                path.parent
                / f"{path.name}.generations"
                / manifest["generation"]
                / "ids.json"
            )
            # Same item count used to pass the old ntotal-only consistency check.
            ids_path.write_text('["x", "y", "z"]', encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "ID generation checksum"):
                FaissCosineIndex.load(path)


@unittest.skipUnless(FAISS_AVAILABLE, "install SPARK's optional vector extra")
class TestVectorIdentityBinding(unittest.TestCase):
    def _build(self, directory: str) -> tuple[Path, FaissCosineIndex]:
        path = Path(directory) / "vectors.faiss"
        index = FaissCosineIndex.build(
            [[1.0, 0.0], [0.0, 1.0]], ["a", "b"]
        )
        index.save(path, embedding_model=MODEL, corpus_sha256=CORPUS)
        return path, index

    def test_save_without_identity_is_refused(self) -> None:
        index = FaissCosineIndex.build([[1.0, 0.0]], ["a"])
        with self.assertRaises(TypeError):
            index.save(Path("unused.faiss"))  # type: ignore[call-arg]

    def test_manifest_records_model_and_corpus_identity(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path, _ = self._build(directory)
            manifest = json.loads(
                path.with_suffix(path.suffix + ".manifest.json").read_text(
                    encoding="utf-8"
                )
            )
            self.assertEqual(manifest["schema"], "spark.faiss-generation/v2")
            self.assertEqual(manifest["embedding_model"], MODEL)
            self.assertEqual(manifest["corpus_sha256"], CORPUS)
            self.assertEqual(manifest["embedding_dimension"], 2)

    def test_mismatched_model_expectation_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path, _ = self._build(directory)
            with self.assertRaisesRegex(ValueError, "embedding model"):
                FaissCosineIndex.load(path, expect_embedding_model="other-model")

    def test_mismatched_corpus_expectation_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path, _ = self._build(directory)
            with self.assertRaisesRegex(ValueError, "corpus"):
                FaissCosineIndex.load(path, expect_corpus_sha256="b" * 64)

    def test_legacy_manifest_without_identity_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path, _ = self._build(directory)
            manifest_path = path.with_suffix(path.suffix + ".manifest.json")
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            del manifest["embedding_model"]
            del manifest["corpus_sha256"]
            manifest["schema"] = "spark.faiss-generation/v1"
            manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "unsupported vector generation"):
                FaissCosineIndex.load(path)


@unittest.skipUnless(FAISS_AVAILABLE, "install SPARK's optional vector extra")
class TestHybridVectorChannel(unittest.TestCase):
    """Real-FAISS end-to-end check of the unified hybrid path."""

    def _ingest_corpus(self, root: Path) -> Path:
        from spark.ingest import ingest_file

        database = root / "spark.db"
        (root / "pubmed.xml").write_bytes(
            b'<?xml version="1.0"?><PubmedArticleSet>'
            b"<PubmedArticle><MedlineCitation><PMID>6601</PMID><Article>"
            b"<ArticleTitle>Cardiac exercise therapy</ArticleTitle>"
            b"<Abstract><AbstractText>Exercise therapy improves cardiac outcomes."
            b"</AbstractText></Abstract></Article></MedlineCitation></PubmedArticle>"
            b"<PubmedArticle><MedlineCitation><PMID>6602</PMID><Article>"
            b"<ArticleTitle>Pediatric asthma control</ArticleTitle>"
            b"<Abstract><AbstractText>Inhaled corticosteroids for asthma."
            b"</AbstractText></Abstract></Article></MedlineCitation></PubmedArticle>"
            b"</PubmedArticleSet>"
        )
        ingest_file(root / "pubmed.xml", database)
        return database

    def test_hybrid_search_with_real_faiss_channel(self) -> None:
        import numpy as np

        from spark.hybrid import hybrid_search, lexical_corpus_identity

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = self._ingest_corpus(root)
            identity = lexical_corpus_identity(database)
            # Hand-built deterministic vectors: 6601 near the query direction,
            # 6602 orthogonal, so the vector channel prefers 6601.
            index = FaissCosineIndex.build(
                [[0.9, 0.1], [0.1, 0.9]], ["6601", "6602"]
            )
            index_path = root / "vectors.faiss"
            index.save(index_path, embedding_model=MODEL, corpus_sha256=identity)
            channel = FaissCosineIndex.load(index_path, expect_corpus_sha256=identity)
            result = hybrid_search(
                database,
                "cardiac therapy",
                5,
                vector_channel=channel,
                embed_query=lambda _query: np.asarray([0.9, 0.1], dtype="float32"),
            )
            self.assertEqual(len(channel), 2)
            self.assertEqual(result["channels"]["dense_vector"], ["6601", "6602"])
            first = result["results"][0]
            self.assertEqual(first["pmid"], "6601")
            self.assertIn("dense_vector", first["fusion_trace"])

    def test_hybrid_refuses_vector_generation_from_other_corpus(self) -> None:
        from spark.hybrid import load_vector_channel

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = self._ingest_corpus(root)
            index = FaissCosineIndex.build([[1.0, 0.0]], ["6601"])
            index_path = root / "vectors.faiss"
            index.save(index_path, embedding_model=MODEL, corpus_sha256="c" * 64)
            with self.assertRaisesRegex(ValueError, "corpus"):
                load_vector_channel(index_path, database)


if __name__ == "__main__":
    unittest.main()

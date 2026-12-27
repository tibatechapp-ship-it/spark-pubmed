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


if __name__ == "__main__":
    unittest.main()

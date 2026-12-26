"""Runtime contract tests for the optional FAISS CPU adapter."""
from __future__ import annotations

import json
import tempfile
import unittest
from importlib.util import find_spec
from pathlib import Path

from spark.vector_index import FaissCosineIndex

FAISS_AVAILABLE = find_spec("faiss") is not None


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
            index.save(path)
            restored = FaissCosineIndex.load(path)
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
            index.save(path)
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


if __name__ == "__main__":
    unittest.main()

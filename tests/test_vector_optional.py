"""Runtime contract tests for the optional FAISS CPU adapter."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

try:
    import faiss  # noqa: F401
except ImportError:
    FAISS_AVAILABLE = False
else:
    FAISS_AVAILABLE = True

from spark.vector_index import FaissCosineIndex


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


if __name__ == "__main__":
    unittest.main()

"""Tests for optional MeSH and local-model adapters."""
from __future__ import annotations

import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

from spark.mesh import expand_mesh_query, ingest_mesh
from spark.rerank import clear_reranker_cache, rerank
from spark.semantic import clear_model_cache, encode_texts

MESH_XML = b"""<?xml version="1.0"?>
<DescriptorRecordSet>
  <DescriptorRecord>
    <DescriptorUI>D000001</DescriptorUI>
    <DescriptorName><String>Heart Diseases</String></DescriptorName>
    <ConceptList><Concept><TermList>
      <Term><String>Heart Disease</String></Term>
      <Term><String>Cardiac Disease</String></Term>
    </TermList></Concept></ConceptList>
    <TreeNumberList><TreeNumber>C14.280</TreeNumber></TreeNumberList>
  </DescriptorRecord>
</DescriptorRecordSet>"""


class TestMeshAdapter(unittest.TestCase):
    def test_ingest_and_exact_synonym_expansion(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "mesh.xml", root / "spark.db"
            source.write_bytes(MESH_XML)
            self.assertEqual(
                ingest_mesh(source, database),
                {"descriptors": 1, "terms": 3, "removed_terms": 0},
            )
            expanded = expand_mesh_query(database, "Cardiac Disease")
            self.assertIn('"Cardiac Disease"', expanded)
            self.assertIn('"Heart Diseases"', expanded)
            self.assertIn('"Heart Disease"', expanded)

    def test_empty_mesh_input_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "empty.xml", root / "spark.db"
            source.write_text("<DescriptorRecordSet/>", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "No MeSH DescriptorRecord"):
                ingest_mesh(source, database)


class TestOptionalModelAdapters(unittest.TestCase):
    def test_model_paths_must_be_staged_locally(self) -> None:
        with self.assertRaises(FileNotFoundError):
            encode_texts("/missing/spark-model", ["test"])
        with self.assertRaises(FileNotFoundError):
            rerank("/missing/spark-reranker", "query", ["passage"])


class _FakeSentenceTransformer:
    instances = 0

    def __init__(self, path, device, local_files_only, trust_remote_code):
        type(self).instances += 1
        self.path = path

    def encode(self, texts, **kwargs):
        return [[0.5, 0.5] for _ in texts]


class _FakeCrossEncoder:
    instances = 0

    def __init__(self, path, device, local_files_only, trust_remote_code):
        type(self).instances += 1

    def predict(self, pairs, **kwargs):
        return [0.9] * len(pairs)


class TestModelInstanceCaching(unittest.TestCase):
    """Batch callers must not reload model weights on every call."""

    def setUp(self) -> None:
        clear_model_cache()
        clear_reranker_cache()
        self.addCleanup(clear_model_cache)
        self.addCleanup(clear_reranker_cache)
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.model_dir = Path(self._temporary.name) / "model"
        self.model_dir.mkdir()

    def _fake_module(self):
        return types.SimpleNamespace(
            SentenceTransformer=_FakeSentenceTransformer,
            CrossEncoder=_FakeCrossEncoder,
        )

    def test_encode_texts_reuses_model_instance_across_calls(self) -> None:
        _FakeSentenceTransformer.instances = 0
        with mock.patch.dict(sys.modules, {"sentence_transformers": self._fake_module()}):
            encode_texts(self.model_dir, ["alpha"])
            encode_texts(self.model_dir, ["beta"])
        self.assertEqual(_FakeSentenceTransformer.instances, 1)

    def test_encode_texts_reloads_for_a_different_device(self) -> None:
        _FakeSentenceTransformer.instances = 0
        with mock.patch.dict(sys.modules, {"sentence_transformers": self._fake_module()}):
            encode_texts(self.model_dir, ["alpha"], device="cpu")
            encode_texts(self.model_dir, ["alpha"], device="cuda:0")
        self.assertEqual(_FakeSentenceTransformer.instances, 2)

    def test_clear_model_cache_forces_reload(self) -> None:
        _FakeSentenceTransformer.instances = 0
        with mock.patch.dict(sys.modules, {"sentence_transformers": self._fake_module()}):
            encode_texts(self.model_dir, ["alpha"])
            clear_model_cache()
            encode_texts(self.model_dir, ["alpha"])
        self.assertEqual(_FakeSentenceTransformer.instances, 2)

    def test_rerank_reuses_model_instance_across_calls(self) -> None:
        _FakeCrossEncoder.instances = 0
        with mock.patch.dict(sys.modules, {"sentence_transformers": self._fake_module()}):
            rerank(self.model_dir, "query", ["p1", "p2"], top_k=1)
            rerank(self.model_dir, "query", ["p1", "p2"], top_k=1)
        self.assertEqual(_FakeCrossEncoder.instances, 1)

    def test_rerank_reloads_after_cache_clear(self) -> None:
        _FakeCrossEncoder.instances = 0
        with mock.patch.dict(sys.modules, {"sentence_transformers": self._fake_module()}):
            rerank(self.model_dir, "query", ["p1"], top_k=1)
            clear_reranker_cache()
            rerank(self.model_dir, "query", ["p1"], top_k=1)
        self.assertEqual(_FakeCrossEncoder.instances, 2)


class TestMeshExpansionSafety(unittest.TestCase):
    def test_missing_mesh_index_fails_with_actionable_error(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "empty.db"
            with self.assertRaisesRegex(ValueError, "mesh-ingest"):
                expand_mesh_query(database, "Heart Diseases")


if __name__ == "__main__":
    unittest.main()

"""Tests for optional MeSH and local-model adapters."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from spark.mesh import expand_mesh_query, ingest_mesh
from spark.rerank import rerank
from spark.semantic import encode_texts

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
            self.assertEqual(ingest_mesh(source, database), {"descriptors": 1, "terms": 3})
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


class TestMeshExpansionSafety(unittest.TestCase):
    def test_missing_mesh_index_fails_with_actionable_error(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "empty.db"
            with self.assertRaisesRegex(ValueError, "mesh-ingest"):
                expand_mesh_query(database, "Heart Diseases")


if __name__ == "__main__":
    unittest.main()

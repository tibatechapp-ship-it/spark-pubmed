"""Tests for MeSH dictionary versioning and atomic replacement.

Encode the verified audit finding: ``ingest_mesh`` was an upsert-only path,
so terms that disappeared between dictionary releases stayed searchable
forever and no version identity was recorded. Imports are now atomic
dictionary replacements with a recorded version, and older versions are
rejected.
"""
from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from spark.mesh import ingest_mesh, mesh_dictionary_version


def _descriptor(ui: str, preferred: str, *synonyms: str) -> str:
    terms = "".join(
        f"      <Term><String>{name}</String></Term>\n"
        for name in (preferred, *synonyms)
    )
    return f"""  <DescriptorRecord>
    <DescriptorUI>{ui}</DescriptorUI>
    <DescriptorName><String>{preferred}</String></DescriptorName>
    <ConceptList><Concept><TermList>
{terms}    </TermList></Concept></ConceptList>
    <TreeNumberList><TreeNumber>C01.539</TreeNumber></TreeNumberList>
  </DescriptorRecord>"""


V1_XML = (
    '<?xml version="1.0"?>\n<DescriptorRecordSet>\n'
    + _descriptor("D000001", "Heart Diseases", "Heart Disease")
    + "\n"
    + _descriptor("D000002", "Liver Diseases", "Liver Disease")
    + "\n</DescriptorRecordSet>\n"
).encode("utf-8")

V2_XML = (
    '<?xml version="1.0"?>\n<DescriptorRecordSet>\n'
    + _descriptor("D000001", "Heart Diseases", "Heart Disease", "Cardiac Disease")
    + "\n</DescriptorRecordSet>\n"
).encode("utf-8")


def _terms(database: Path) -> set[tuple[str, str]]:
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
        return set(
            connection.execute("SELECT descriptor_ui, term FROM mesh_terms").fetchall()
        )
    finally:
        connection.close()


class MeshVersioningTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)
        self.database = self.root / "mesh.db"

    def write_xml(self, name: str, payload: bytes) -> Path:
        path = self.root / name
        path.write_bytes(payload)
        return path


class TestDictionaryReplacement(MeshVersioningTestBase):
    def test_replacement_removes_disappeared_terms_and_records_version(self) -> None:
        first = ingest_mesh(
            self.write_xml("v1.xml", V1_XML), self.database, dictionary_version="2026a"
        )
        self.assertEqual(first["descriptors"], 2)
        self.assertEqual(first["terms"], 4)
        self.assertEqual(first["removed_terms"], 0)
        self.assertEqual(first["dictionary_version"], "2026a")
        self.assertEqual(mesh_dictionary_version(_open(self.database)), "2026a")

        second = ingest_mesh(
            self.write_xml("v2.xml", V2_XML), self.database, dictionary_version="2026b"
        )
        self.assertEqual(second["terms"], 3)
        self.assertEqual(second["removed_terms"], 4)
        self.assertEqual(second["dictionary_version"], "2026b")
        self.assertEqual(
            _terms(self.database),
            {("D000001", "Heart Diseases"), ("D000001", "Heart Disease"),
             ("D000001", "Cardiac Disease")},
        )

    def test_older_version_is_rejected_and_dictionary_is_untouched(self) -> None:
        ingest_mesh(self.write_xml("v2.xml", V2_XML), self.database,
                    dictionary_version="2026b")
        with self.assertRaisesRegex(ValueError, "older version 2026a"):
            ingest_mesh(self.write_xml("v1.xml", V1_XML), self.database,
                        dictionary_version="2026a")
        self.assertEqual(
            _terms(self.database),
            {("D000001", "Heart Diseases"), ("D000001", "Heart Disease"),
             ("D000001", "Cardiac Disease")},
        )
        self.assertEqual(mesh_dictionary_version(_open(self.database)), "2026b")

    def test_same_version_reimport_is_allowed_and_idempotent(self) -> None:
        ingest_mesh(self.write_xml("v2.xml", V2_XML), self.database,
                    dictionary_version="2026b")
        again = ingest_mesh(self.write_xml("v2-again.xml", V2_XML), self.database,
                            dictionary_version="2026b")
        self.assertEqual(again["removed_terms"], 3)
        self.assertEqual(again["terms"], 3)
        self.assertEqual(mesh_dictionary_version(_open(self.database)), "2026b")

    def test_unversioned_import_still_replaces_atomically(self) -> None:
        ingest_mesh(self.write_xml("v1.xml", V1_XML), self.database)
        self.assertIsNone(mesh_dictionary_version(_open(self.database)))
        ingest_mesh(self.write_xml("v2.xml", V2_XML), self.database)
        self.assertEqual(len(_terms(self.database)), 3)
        self.assertIsNone(mesh_dictionary_version(_open(self.database)))

    def test_empty_version_string_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "non-empty"):
            ingest_mesh(self.write_xml("v1.xml", V1_XML), self.database,
                        dictionary_version="   ")


class TestLegacyMigration(MeshVersioningTestBase):
    def test_existing_unversioned_database_is_upgraded_in_place(self) -> None:
        connection = sqlite3.connect(self.database)
        try:
            connection.executescript(
                """
                CREATE TABLE mesh_terms (
                    descriptor_ui TEXT NOT NULL,
                    term TEXT NOT NULL,
                    is_preferred INTEGER NOT NULL,
                    tree_numbers_json TEXT NOT NULL,
                    record_sha256 TEXT NOT NULL,
                    PRIMARY KEY(descriptor_ui, term)
                );
                INSERT INTO mesh_terms VALUES ('D099999', 'Stale Term', 1, '[]', 'x');
                """
            )
            connection.commit()
        finally:
            connection.close()

        ingest_mesh(self.write_xml("v2.xml", V2_XML), self.database,
                    dictionary_version="2026b")
        self.assertEqual(mesh_dictionary_version(_open(self.database)), "2026b")
        self.assertNotIn(("D099999", "Stale Term"), _terms(self.database))
        self.assertEqual(len(_terms(self.database)), 3)


def _open(database: Path) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{database}?mode=ro", uri=True)


if __name__ == "__main__":
    unittest.main()

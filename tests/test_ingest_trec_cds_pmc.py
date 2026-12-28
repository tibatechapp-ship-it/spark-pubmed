from __future__ import annotations

import hashlib
import io
import sqlite3
import tarfile
import tempfile
import unittest
from pathlib import Path

from scripts.ingest_trec_cds_pmc import (
    PmcIngestError,
    _load_official_pmcid_inventory,
    _source_identity_sha256,
    ingest_archive,
    initialize_database,
    parse_pmc_nxml,
)


def nxml(pmcid: str = "12345") -> bytes:
    return (
        f'<article><front><article-meta><article-id pub-id-type="pmc">{pmcid}'
        "</article-id><title-group><article-title>Clinical trial title</article-title>"
        "</title-group><abstract><p>Abstract evidence phrase.</p></abstract>"
        "</article-meta></front><body><sec><p>Full text body evidence.</p></sec></body></article>"
    ).encode()


class TestPmcNxmlIngestion(unittest.TestCase):
    def test_source_identity_ignores_volatile_manifest_fields(self):
        manifest = {
            "schema": "spark.trec-cds-pmc-snapshot/v1",
            "collection": "TREC CDS 2015 PMC Open Access Subset",
            "snapshot_date": "2014-01-21",
            "official_document_count": 733138,
            "official_pmcid_list_sha256": "a" * 64,
            "verified_at_utc_epoch": 100,
            "bundles": [
                {
                    "file": f"pmc-text-{index:02d}.tar.gz",
                    "archive_sha256": str(index) * 64,
                    "nxml_members": 183284,
                    "unique_pmcids": 183284,
                    "resumed": False,
                }
                for index in range(4)
            ],
        }
        first = _source_identity_sha256(manifest)
        manifest["verified_at_utc_epoch"] = 200
        manifest["bundles"][0]["resumed"] = True
        self.assertEqual(first, _source_identity_sha256(manifest))
        manifest["bundles"][0]["archive_sha256"] = "f" * 64
        self.assertNotEqual(first, _source_identity_sha256(manifest))
        manifest["bundles"].append(dict(manifest["bundles"][0]))
        with self.assertRaisesRegex(PmcIngestError, "exactly the four official bundles"):
            _source_identity_sha256(manifest)

    def test_official_inventory_is_hash_and_count_verified(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            payload = b"12345\n67890\n"
            (root / "pmcid.list.txt").write_bytes(payload)
            digest = hashlib.sha256(payload).hexdigest()
            self.assertEqual(
                _load_official_pmcid_inventory(root, digest, expected_count=2),
                {"12345", "67890"},
            )

    def test_official_inventory_rejects_hash_mismatch_and_duplicates(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            path = root / "pmcid.list.txt"
            path.write_text("12345\n12345\n", encoding="utf-8")
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            with self.assertRaisesRegex(PmcIngestError, "duplicate official PMCID"):
                _load_official_pmcid_inventory(root, digest, expected_count=2)
            with self.assertRaisesRegex(PmcIngestError, "SHA-256"):
                _load_official_pmcid_inventory(root, "0" * 64, expected_count=2)

    def test_parse_preserves_pmcid_and_full_text_fields(self):
        record = parse_pmc_nxml(nxml(), member_name="12345.nxml")
        self.assertEqual(record["pmcid"], "12345")
        self.assertEqual(record["title"], "Clinical trial title")
        self.assertIn("Abstract evidence phrase", record["abstract"])
        self.assertIn("Full text body evidence", record["body"])

    def test_rejects_mismatched_filename_and_pmcid(self):
        with self.assertRaisesRegex(PmcIngestError, "filename/PMCID mismatch"):
            parse_pmc_nxml(nxml(), member_name="12346.nxml")

    def test_rejects_entity_declarations(self):
        payload = (
            b'<!DOCTYPE article [<!ENTITY x "expanded">]>'
            b'<article><article-id pub-id-type="pmc">12345</article-id></article>'
        )
        with self.assertRaises(PmcIngestError):
            parse_pmc_nxml(payload, member_name="12345.nxml")

    def test_ingest_archive_is_transactional_and_idempotent(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive_path = root / "pmc-text-00.tar.gz"
            with tarfile.open(archive_path, "w:gz") as archive:
                payload = nxml()
                info = tarfile.TarInfo("articles/12345.nxml")
                info.size = len(payload)
                archive.addfile(info, io.BytesIO(payload))

            database = root / "pmc.sqlite3"
            with sqlite3.connect(database) as connection:
                initialize_database(connection)
                first = ingest_archive(connection, archive_path)
                second = ingest_archive(connection, archive_path)
                self.assertFalse(first["already_ingested"])
                self.assertTrue(second["already_ingested"])
                self.assertEqual(
                    connection.execute("SELECT COUNT(*) FROM pmc_docs").fetchone()[0], 1
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT pmcid FROM pmc_fts WHERE pmc_fts MATCH 'evidence'"
                    ).fetchone()[0],
                    "12345",
                )

    def test_duplicate_pmcid_rolls_back_entire_archive(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive_path = root / "pmc-text-00.tar.gz"
            with tarfile.open(archive_path, "w:gz") as archive:
                for name in ("12345.nxml", "copy/12345.nxml"):
                    payload = nxml()
                    info = tarfile.TarInfo(name)
                    info.size = len(payload)
                    archive.addfile(info, io.BytesIO(payload))
            database = root / "pmc.sqlite3"
            with sqlite3.connect(database) as connection:
                initialize_database(connection)
                with self.assertRaises(sqlite3.IntegrityError):
                    ingest_archive(connection, archive_path)
                self.assertEqual(
                    connection.execute("SELECT COUNT(*) FROM pmc_docs").fetchone()[0], 0
                )
                self.assertEqual(
                    connection.execute("SELECT COUNT(*) FROM pmc_ingest_state").fetchone()[0],
                    0,
                )


if __name__ == "__main__":
    unittest.main()

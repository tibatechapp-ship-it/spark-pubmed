from __future__ import annotations

import hashlib
import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from scripts.prepare_trec_cds_pmc import (
    CollectionError,
    _parse_official_pmcids,
    _pmcid_from_nxml,
    download_resumable,
    prepare,
    verify_bundle,
)


class TestTrecCdsPmcPreparation(unittest.TestCase):
    def test_official_inventory_rejects_duplicate_and_invalid_encoding(self):
        with self.assertRaisesRegex(CollectionError, "duplicate PMCID"):
            _parse_official_pmcids(b"12345\nPMC12345\n")
        with self.assertRaisesRegex(CollectionError, "not valid UTF-8"):
            _parse_official_pmcids(b"\\xff")

    def test_verify_only_uses_saved_inventory_without_network(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            identifiers = ["12345", "12346", "12347", "12348"]
            inventory = ("\n".join(identifiers) + "\n").encode()
            (root / "pmcid.list.txt").write_bytes(inventory)
            digest = hashlib.sha256(inventory).hexdigest()
            for index, identifier in enumerate(identifiers):
                payload = (
                    f'<article><article-id pub-id-type="pmc">{identifier}</article-id></article>'
                ).encode()
                with tarfile.open(root / f"pmc-text-{index:02d}.tar.gz", "w:gz") as archive:
                    info = tarfile.TarInfo(f"{identifier}.nxml")
                    info.size = len(payload)
                    archive.addfile(info, io.BytesIO(payload))
            manifest = {
                "schema": "spark.trec-cds-pmc-snapshot/v1",
                "collection": "TREC CDS 2015 PMC Open Access Subset",
                "snapshot_date": "2014-01-21",
                "official_document_count": 4,
                "official_pmcid_list_url": "https://trec-cds.org/pmcid.list.txt",
                "official_pmcid_list_sha256": digest,
                "bundles": [],
                "verification": "passed",
            }
            (root / "trec-cds-2015-pmc-manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
            with (
                patch("scripts.prepare_trec_cds_pmc.EXPECTED_UNIQUE_PMCIDS", 4),
                patch(
                    "scripts.prepare_trec_cds_pmc.BUNDLES",
                    tuple(f"pmc-text-{index:02d}.tar.gz" for index in range(4)),
                ),
                patch(
                    "scripts.prepare_trec_cds_pmc._request",
                    side_effect=AssertionError("verify-only must not access the network"),
                ),
            ):
                result = prepare(root, download=False, verify_only=True)
            self.assertEqual(result["verification"], "passed")
            self.assertEqual(result["unique_pmcids_verified"], 4)
            self.assertEqual(len(result["bundles"]), 4)

    def test_resume_rejects_partial_content_range_before_appending(self):
        with tempfile.TemporaryDirectory() as temporary:
            destination = Path(temporary) / "bundle.tar.gz"
            partial = destination.with_name(destination.name + ".part")
            partial.write_bytes(b"abc")
            response = MagicMock()
            response.status = 206
            response.headers = {"Content-Range": "bytes 3-4/6"}
            metadata = {
                "content_length": 6,
                "etag": '"stable"',
                "last_modified": "",
                "accept_ranges": True,
                "url": "https://example.invalid/bundle.tar.gz",
            }
            with (
                patch("scripts.prepare_trec_cds_pmc._remote_metadata", return_value=metadata),
                patch("scripts.prepare_trec_cds_pmc._request", return_value=response),
                self.assertRaisesRegex(CollectionError, "incomplete or inconsistent Content-Range"),
            ):
                download_resumable(metadata["url"], destination)
            self.assertEqual(partial.read_bytes(), b"abc")
            response.close.assert_called_once()

    def test_extracts_numeric_pmcid_from_nxml(self):
        payload = (
            b'<article><front><article-meta>'
            b'<article-id pub-id-type="pmc">PMC12345</article-id>'
            b'</article-meta></front></article>'
        )
        self.assertEqual(_pmcid_from_nxml(io.BytesIO(payload), "aa/12345.nxml"), "12345")

    def test_rejects_filename_and_embedded_pmcid_mismatch(self):
        payload = b'<article><article-id pub-id-type="pmc">12345</article-id></article>'
        with self.assertRaisesRegex(CollectionError, "filename/PMCID mismatch"):
            _pmcid_from_nxml(io.BytesIO(payload), "12346.nxml")

    def test_rejects_nxml_without_one_consistent_pmcid(self):
        payload = b"<article><front/></article>"
        with self.assertRaisesRegex(CollectionError, "exactly one consistent PMCID"):
            _pmcid_from_nxml(io.BytesIO(payload), "12345.nxml")

    def test_rejects_unsafe_archive_path(self):
        payload = b'<article><article-id pub-id-type="pmc">12345</article-id></article>'
        with self.assertRaisesRegex(CollectionError, "unsafe archive member path"):
            _pmcid_from_nxml(io.BytesIO(payload), "../12345.nxml")

    def test_rejects_entity_expansion_in_official_nxml(self):
        payload = (
            b'<!DOCTYPE article [<!ENTITY x "expanded">]>'
            b'<article><article-id pub-id-type="pmc">12345</article-id>'
            b'<body>&x;</body></article>'
        )
        with self.assertRaisesRegex(CollectionError, "entity declarations"):
            _pmcid_from_nxml(io.BytesIO(payload), "12345.nxml")

    def test_verifies_one_bundle_without_comparing_it_to_whole_collection(self):
        payload = b'<article><article-id pub-id-type="pmc">12345</article-id></article>'
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "pmc-text-00.tar.gz"
            with tarfile.open(path, "w:gz") as archive:
                info = tarfile.TarInfo("subdir/12345.nxml")
                info.size = len(payload)
                archive.addfile(info, io.BytesIO(payload))
            summary, identifiers = verify_bundle(path)
        self.assertEqual(identifiers, {"12345"})
        self.assertEqual(summary["nxml_members"], 1)
        self.assertEqual(summary["unique_pmcids"], 1)
        self.assertEqual(summary["file"], "pmc-text-00.tar.gz")

    def test_rejects_non_regular_archive_members(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "bad.tar.gz"
            with tarfile.open(path, "w:gz") as archive:
                info = tarfile.TarInfo("link.nxml")
                info.type = tarfile.SYMTYPE
                info.linkname = "target"
                archive.addfile(info)
            with self.assertRaisesRegex(CollectionError, "non-regular archive member"):
                verify_bundle(path)


if __name__ == "__main__":
    unittest.main()

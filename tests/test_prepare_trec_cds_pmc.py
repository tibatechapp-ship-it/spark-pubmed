from __future__ import annotations

import io
import tarfile
import tempfile
import unittest
from unittest.mock import MagicMock, patch
from pathlib import Path

from scripts.prepare_trec_cds_pmc import (
    CollectionError,
    _pmcid_from_nxml,
    download_resumable,
    verify_bundle,
)


class TestTrecCdsPmcPreparation(unittest.TestCase):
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

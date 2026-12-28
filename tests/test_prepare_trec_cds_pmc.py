from __future__ import annotations

import io
import tarfile
import tempfile
import unittest
from pathlib import Path

from scripts.prepare_trec_cds_pmc import (
    CollectionError,
    _pmcid_from_nxml,
    verify_bundle,
)


class TestTrecCdsPmcPreparation(unittest.TestCase):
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

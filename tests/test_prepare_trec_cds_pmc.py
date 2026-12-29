from __future__ import annotations

import hashlib
import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from scripts import prepare_trec_cds_pmc as tool
from scripts.prepare_trec_cds_pmc import (
    CollectionError,
    _parse_official_pmcids,
    _pmcid_from_nxml,
    download_resumable,
    prepare,
    verify_bundle,
)


def pinned_inventory(articles: int, digest: str, valid: int | None = None):
    """Stub the organizers' identity pins (article count, valid-PMCID count, list hash)."""
    return patch.multiple(
        "scripts.prepare_trec_cds_pmc",
        EXPECTED_ARTICLES=articles,
        EXPECTED_VALID_PMCIDS=articles if valid is None else valid,
        KNOWN_OFFICIAL_LIST_SHA256=digest,
    )


class TestTrecCdsPmcPreparation(unittest.TestCase):
    def test_official_inventory_rejects_duplicate_and_invalid_encoding(self):
        with self.assertRaisesRegex(CollectionError, "duplicate PMCID"):
            _parse_official_pmcids(b"12345\nPMC12345\n")
        with self.assertRaisesRegex(CollectionError, "not valid UTF-8"):
            _parse_official_pmcids(b"\xff")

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
                "official_valid_pmcids": 5,
                "official_pmcid_list_url": "https://trec-cds.org/pmcid.list.txt",
                "official_pmcid_list_sha256": digest,
                "bundles": [],
                "verification": "passed",
            }
            (root / "trec-cds-2015-pmc-manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
            # Four articles, five valid PMCIDs: the list is a whitelist that
            # may name more PMCIDs than the archives hold, as the real one does.
            (root / "pmcid.list.txt").write_bytes(inventory + b"12399\n")
            digest = hashlib.sha256((root / "pmcid.list.txt").read_bytes()).hexdigest()
            manifest["official_pmcid_list_sha256"] = digest
            (root / "trec-cds-2015-pmc-manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
            with (
                pinned_inventory(4, digest, valid=5),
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
            self.assertEqual(result["valid_pmcids_without_article"], 1)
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
        self.assertEqual(_pmcid_from_nxml(io.BytesIO(payload), "aa/12345.nxml"), ("12345", "12345"))

    def test_embedded_pmcid_mismatch_is_keyed_by_filename_and_recorded(self):
        # Measured in the official pmc-text-00: 105 of 200,000 members carry
        # another valid PMCID. The archive member is the document authority.
        payload = b'<article><article-id pub-id-type="pmc">12345</article-id></article>'
        self.assertEqual(
            _pmcid_from_nxml(io.BytesIO(payload), "12346.nxml"), ("12346", "12345")
        )
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "pmc-text-00.tar.gz"
            with tarfile.open(path, "w:gz") as archive:
                info = tarfile.TarInfo("2275371.nxml")
                info.size = len(payload)
                archive.addfile(info, io.BytesIO(payload))
            summary, identifiers = verify_bundle(path)
        self.assertEqual(identifiers, {"2275371"})
        self.assertEqual(summary["embedded_pmcid_mismatches"], 1)
        self.assertEqual(
            summary["embedded_pmcid_mismatch_members"],
            [{"member": "2275371.nxml", "pmcid": "2275371", "embedded_pmcid": "12345"}],
        )

    def test_refuses_archive_documents_outside_the_valid_list_and_wrong_article_count(self):
        payload = b'<article><article-id pub-id-type="pmc">12345</article-id></article>'
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for index, identifier in enumerate(["12345", "12346", "12347", "12348"]):
                with tarfile.open(root / f"pmc-text-{index:02d}.tar.gz", "w:gz") as archive:
                    info = tarfile.TarInfo(f"{identifier}.nxml")
                    info.size = len(payload.replace(b"12345", identifier.encode()))
                    archive.addfile(
                        info, io.BytesIO(payload.replace(b"12345", identifier.encode()))
                    )
            (root / "pmcid.list.txt").write_bytes(b"12345\n12346\n12347\n12348\n12349\n")
            digest = hashlib.sha256((root / "pmcid.list.txt").read_bytes()).hexdigest()
            manifest = {
                "schema": "spark.trec-cds-pmc-snapshot/v1",
                "collection": "TREC CDS 2015 PMC Open Access Subset",
                "snapshot_date": "2014-01-21",
                "official_document_count": 4,
                "official_valid_pmcids": 5,
                "official_pmcid_list_url": "https://trec-cds.org/pmcid.list.txt",
                "official_pmcid_list_sha256": digest,
                "bundles": [],
                "verification": "passed",
            }
            (root / "trec-cds-2015-pmc-manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
            with (
                pinned_inventory(4, digest, valid=5),
                patch("scripts.prepare_trec_cds_pmc._request") as network,
            ):
                result = prepare(root, download=False, verify_only=True)
            network.assert_not_called()
            self.assertEqual(result["valid_pmcids_without_article"], 1)
            # An archive document outside the valid list is refused even when the
            # list and article counts match their pins.
            shortened = b"12345\n12346\n12347\n"
            shortened_digest = hashlib.sha256(shortened).hexdigest()
            (root / "pmcid.list.txt").write_bytes(shortened)
            manifest["official_pmcid_list_sha256"] = shortened_digest
            manifest["official_valid_pmcids"] = 3
            (root / "trec-cds-2015-pmc-manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
            with (
                pinned_inventory(4, shortened_digest, valid=3),
                self.assertRaisesRegex(CollectionError, "outside the organizers' valid-PMCID"),
            ):
                prepare(root, download=False, verify_only=True)
            # An article total other than the organizers' published count fails closed.
            (root / "pmcid.list.txt").write_bytes(shortened + b"12348\n12399\n")
            five = hashlib.sha256(shortened + b"12348\n12399\n").hexdigest()
            manifest["official_pmcid_list_sha256"] = five
            manifest["official_document_count"] = 5
            manifest["official_valid_pmcids"] = 5
            (root / "trec-cds-2015-pmc-manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
            with (
                pinned_inventory(5, five, valid=5),
                self.assertRaisesRegex(CollectionError, "combined article count mismatch"),
            ):
                prepare(root, download=False, verify_only=True)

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

    def test_official_inventory_rejects_non_ascii_digits(self):
        # str.isdigit() accepts Arabic-Indic digits and superscripts; PMCIDs are ASCII only.
        with self.assertRaisesRegex(CollectionError, "invalid PMCID"):
            _parse_official_pmcids("١٢٣\n".encode())
        with self.assertRaisesRegex(CollectionError, "invalid PMCID"):
            _parse_official_pmcids(b"\xc2\xb2\xc2\xb3\n")

    def test_nxml_filename_must_be_an_ascii_numeric_pmcid(self):
        payload = b'<article><article-id pub-id-type="pmc">12345</article-id></article>'
        with self.assertRaisesRegex(CollectionError, "unexpected NXML filename"):
            _pmcid_from_nxml(io.BytesIO(payload), "\u0661\u0662.nxml")

    def test_refuses_redirects_outside_the_official_origins(self):
        handler = tool._TrustedRedirect()
        request = tool.urllib.request.Request("https://trec-cds.org/pmcid.list.txt")
        for target in (
            "https://evil.example.net/pmcid.list.txt",
            "http://trec-cds.org/pmcid.list.txt",
            "https://trec-cds.org.evil.example.net/",
            "https://user:pw@trec-cds.org/",
        ):
            with self.subTest(target=target), self.assertRaisesRegex(
                CollectionError, "untrusted origin"
            ):
                handler.redirect_request(request, None, 301, "Moved", {"Location": target}, target)
        allowed = handler.redirect_request(
            request, None, 301, "Moved", {"Location": tool.BUNDLE_BASE},
            tool.BUNDLE_BASE + "pmc-text-00.tar.gz",
        )
        self.assertEqual(allowed.full_url, tool.BUNDLE_BASE + "pmc-text-00.tar.gz")

    def test_refuses_requests_outside_the_official_origins(self):
        for url in (
            "http://trec-cds.org/pmcid.list.txt",
            "https://trec-cds.org.evil.example.net/pmcid.list.txt",
            "https://evil.example.net/pmc-text-00.tar.gz",
        ):
            with self.subTest(url=url), self.assertRaisesRegex(CollectionError, "trusted official"):
                tool._request(url)

    def test_refuses_inventory_content_other_than_the_pinned_list(self):
        # A manifest that claims the pinned identity still fails closed when the
        # saved organizers' list is not the pinned content.
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            inventory = b"12345\n"
            (root / "pmcid.list.txt").write_bytes(inventory)
            manifest = {
                "schema": "spark.trec-cds-pmc-snapshot/v1",
                "collection": "TREC CDS 2015 PMC Open Access Subset",
                "snapshot_date": "2014-01-21",
                "official_document_count": 1,
                "official_valid_pmcids": 1,
                "official_pmcid_list_url": "https://trec-cds.org/pmcid.list.txt",
                "official_pmcid_list_sha256": hashlib.sha256(inventory).hexdigest(),
                "bundles": [],
                "verification": "passed",
            }
            (root / "trec-cds-2015-pmc-manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
            with pinned_inventory(1, "0" * 64), self.assertRaisesRegex(
                CollectionError, "differs from the pinned inventory"
            ):
                prepare(root, download=False, verify_only=True)

    def test_not_well_formed_member_is_counted_listed_and_still_a_document(self):
        # Official pmc-text-01 contains a member that is not well-formed XML
        # (measured on the organizers' archive); the archive is the authority.
        broken = b'<article><article-id pub-id-type="pmc">12345</article-id><body>ab'
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "pmc-text-01.tar.gz"
            with tarfile.open(path, "w:gz") as archive:
                intact = b'<article><article-id pub-id-type="pmc">2771651</article-id></article>'
                for name, payload in (("2771650.nxml", broken), ("2771651.nxml", intact)):
                    info = tarfile.TarInfo(name)
                    info.size = len(payload)
                    archive.addfile(info, io.BytesIO(payload))
            summary, identifiers = verify_bundle(path)
        self.assertEqual(identifiers, {"2771650", "2771651"})
        self.assertEqual(summary["nxml_members"], 2)
        self.assertEqual(summary["malformed_members"], 1)
        self.assertEqual(
            [m["pmcid"] for m in summary["malformed_member_list"]], ["2771650"]
        )
        self.assertIn("not well-formed", summary["malformed_member_list"][0]["error"])

    def test_unsafe_xml_is_still_refused_not_recorded(self):
        payload = (
            b'<!DOCTYPE article [<!ENTITY x "expanded">]>'
            b'<article><article-id pub-id-type="pmc">12345</article-id></article>'
        )
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "bad.tar.gz"
            with tarfile.open(path, "w:gz") as archive:
                info = tarfile.TarInfo("12345.nxml")
                info.size = len(payload)
                archive.addfile(info, io.BytesIO(payload))
            with self.assertRaisesRegex(CollectionError, "unsafe NXML"):
                verify_bundle(path)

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

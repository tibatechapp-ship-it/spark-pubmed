from __future__ import annotations

import contextlib
import hashlib
import io
import json
import sqlite3
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import ingest_trec_cds_pmc as mod
from scripts.ingest_trec_cds_pmc import (
    PmcIngestError,
    _load_official_pmcid_inventory,
    _pmcid_set_sha256,
    _source_identity_sha256,
    ingest_archive,
    ingest_verified_collection,
    initialize_database,
    parse_pmc_nxml,
)
from scripts.prepare_trec_cds_pmc import prepare

BUNDLE_NAMES = tuple(f"pmc-text-{index:02d}.tar.gz" for index in range(4))


def write_bundle(path: Path, members: dict[str, bytes]) -> None:
    with tarfile.open(path, "w:gz") as archive:
        for name, payload in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            archive.addfile(info, io.BytesIO(payload))


def build_verified_collection(
    root: Path,
    *,
    texts: dict[str, str] | None = None,
    members: dict[int, dict[str, bytes]] | None = None,
) -> dict:
    """Offline prepare(verify-only) -> full-collection import over a tiny pinned inventory.

    ``texts`` replaces the body text of one fixture article; ``members``
    replaces the whole member map of a bundle index with raw payloads.
    """
    texts = texts or {}
    members = members or {}
    identifiers = [f"1234{index}" for index in range(4)]
    # Five valid PMCIDs but four articles, as in the real collection.
    inventory = ("\n".join(identifiers + ["12399"]) + "\n").encode()
    (root / "pmcid.list.txt").write_bytes(inventory)
    digest = hashlib.sha256(inventory).hexdigest()
    for index, identifier in enumerate(identifiers):
        write_bundle(
            root / BUNDLE_NAMES[index],
            members.get(index) or {f"{identifier}.nxml": nxml(identifier).replace(
                b"Full text body evidence.",
                texts.get(identifier, "Full text body evidence.").encode(),
            )},
        )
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
        patch.multiple(
            "scripts.prepare_trec_cds_pmc",
            EXPECTED_ARTICLES=4,
            EXPECTED_VALID_PMCIDS=5,
            KNOWN_OFFICIAL_LIST_SHA256=digest,
        ),
        patch.multiple(
                    "scripts.ingest_trec_cds_pmc", EXPECTED_ARTICLES=4, EXPECTED_VALID_PMCIDS=5
                ),
        patch("scripts.prepare_trec_cds_pmc._request", side_effect=AssertionError("network")),
    ):
        prepare(root, download=False, verify_only=True)
        return ingest_verified_collection(
            root / "trec-cds-2015-pmc-manifest.json", root, root / "trec.sqlite3"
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

    def test_official_inventory_rejects_non_ascii_digits(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            payload = "\u0661\u0662\u0663\n".encode()
            (root / "pmcid.list.txt").write_bytes(payload)
            with self.assertRaisesRegex(PmcIngestError, "invalid official PMCID"):
                _load_official_pmcid_inventory(
                    root, hashlib.sha256(payload).hexdigest(), expected_count=1
                )

    def test_parse_rejects_non_ascii_numeric_filename(self):
        with self.assertRaisesRegex(PmcIngestError, "numeric PMCID"):
            parse_pmc_nxml(nxml(), member_name="\u0661\u0662.nxml")

    def test_pmcid_set_fingerprint_is_the_canonical_newline_encoding(self):
        # Must equal the encoding the evaluator recomputes independently.
        expected = hashlib.sha256(b"12345\n67890\n").hexdigest()
        with sqlite3.connect(":memory:") as connection:
            connection.execute("CREATE TABLE pmc_docs (pmcid TEXT)")
            connection.executemany("INSERT INTO pmc_docs VALUES (?)", [("67890",), ("12345",)])
            self.assertEqual(_pmcid_set_sha256(connection), expected)

    def test_full_collection_import_gates_resources_and_closed_connection(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            database = root / "trec.sqlite3"
            result = build_verified_collection(root)
            self.assertEqual(result["status"], "passed")
            self.assertEqual((result["documents"], result["fts_documents"]), (4, 4))
            self.assertEqual(result["valid_pmcids_without_article"], 1)
            self.assertEqual(result["official_pmcid_set_sha256"], _pmcid_set_sha256_fixture())
            self.assertGreater(result["timing_seconds"], 0)
            self.assertGreater(result["peak_rss_bytes"], 0)
            storage = result["storage"]
            self.assertGreater(storage["database_bytes"], 0)
            self.assertEqual(storage["wal_bytes"], 0, "WAL must be checkpointed before hand-off")
            # Re-running the unchanged collection is idempotent and leaves fingerprints intact.
            with patch.multiple(
                    "scripts.ingest_trec_cds_pmc", EXPECTED_ARTICLES=4, EXPECTED_VALID_PMCIDS=5
                ):
                again = ingest_verified_collection(
                    root / "trec-cds-2015-pmc-manifest.json", root, database
                )
            self.assertTrue(all(item["already_ingested"] for item in again["bundles"]))
            self.assertEqual(again["logical_content_sha256"], result["logical_content_sha256"])

    def test_import_refuses_collection_that_no_longer_matches_the_inventory(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            build_verified_collection(root)
            database = root / "trec.sqlite3"
            with contextlib.closing(sqlite3.connect(database)) as connection:
                connection.execute("DELETE FROM pmc_docs WHERE pmcid='12341'")
                connection.commit()
            with (
                patch.multiple(
                    "scripts.ingest_trec_cds_pmc", EXPECTED_ARTICLES=4, EXPECTED_VALID_PMCIDS=5
                ),
                self.assertRaisesRegex(PmcIngestError, "corpus count gate failed"),
            ):
                ingest_verified_collection(
                    root / "trec-cds-2015-pmc-manifest.json", root, database
                )

    def test_parse_preserves_pmcid_and_full_text_fields(self):
        record = parse_pmc_nxml(nxml(), member_name="12345.nxml")
        self.assertEqual(record["pmcid"], "12345")
        self.assertEqual(record["title"], "Clinical trial title")
        self.assertIn("Abstract evidence phrase", record["abstract"])
        self.assertIn("Full text body evidence", record["body"])

    def test_embedded_pmcid_mismatch_is_keyed_by_filename_and_recorded(self):
        record = parse_pmc_nxml(nxml(), member_name="12346.nxml")
        self.assertEqual((record["pmcid"], record["embedded_pmcid"]), ("12346", "12345"))
        self.assertEqual(
            parse_pmc_nxml(nxml(), member_name="12345.nxml")["embedded_pmcid"], "12345"
        )

    def test_member_without_searchable_text_is_indexed_empty_and_counted(self):
        # Official bundles contain members with no title/abstract/body; refusing
        # them would abort a full import. They stay in the corpus count.
        payload = b'<article><article-id pub-id-type="pmc">12345</article-id></article>'
        record = parse_pmc_nxml(payload, member_name="12345.nxml")
        self.assertEqual(
            (record["pmcid"], record["title"], record["abstract"], record["body"]),
            ("12345", "", "", ""),
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            result = build_verified_collection(root, members={0: {"12340.nxml": payload}})
            self.assertEqual(result["documents"], 4)
            self.assertEqual(result["documents_without_searchable_text"], 1)

    def test_not_well_formed_member_is_indexed_empty_and_counted(self):
        with self.assertRaisesRegex(mod.MalformedNxmlError, "malformed NXML"):
            parse_pmc_nxml(b"<article><body>ab", member_name="2771650.nxml")
        payload = b'<article><article-id pub-id-type="pmc">12340</article-id><body>a\x0cb'
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            result = build_verified_collection(
                root, members={0: {"12340.nxml": payload}}
            )
            self.assertEqual(result["documents"], 4)
            self.assertEqual(result["documents_with_unparseable_nxml"], 1)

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


def _pmcid_set_sha256_fixture() -> str:
    joined = "\n".join(f"1234{index}" for index in range(4)) + "\n"
    return hashlib.sha256(joined.encode("ascii")).hexdigest()


if __name__ == "__main__":
    unittest.main()

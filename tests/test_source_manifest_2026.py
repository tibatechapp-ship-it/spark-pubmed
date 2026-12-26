"""2026 continuation naming and official-md5 tests for source identity.

Each test encodes a fact verified against the official NLM documentation:
the 2026 baseline runs ``pubmed26n0001`` through ``pubmed26n1334`` and the
first update file is ``pubmed26n1335``; NLM ships ``.md5`` sidecars and
instructs that they "must be used to verify the integrity of the XML".
"""
from __future__ import annotations

import gzip
import hashlib
import tempfile
import unittest
from pathlib import Path

from spark.snapshot_manager import SnapshotStore
from spark.source_manifest import (
    BASELINE,
    UPDATE,
    UPDATE_START_SEQUENCES,
    build_source_manifest,
    first_sequence,
    parse_pubmed_filename,
)
from spark.update_coordinator import IngestAbortedError, run_ingestion


def _article(pmid: str, title: str, abstract: str) -> str:
    return f"""  <PubmedArticle>
    <MedlineCitation>
      <PMID>{pmid}</PMID>
      <Article>
        <ArticleTitle>{title}</ArticleTitle>
        <Abstract><AbstractText>{abstract}</AbstractText></Abstract>
      </Article>
    </MedlineCitation>
  </PubmedArticle>"""


def _xml(*articles: str, deletes: tuple[str, ...] = ()) -> bytes:
    delete_block = ""
    if deletes:
        pmids = "".join(f"    <PMID>{pmid}</PMID>\n" for pmid in deletes)
        delete_block = f"  <DeleteCitation>\n{pmids}  </DeleteCitation>\n"
    body = '<?xml version="1.0"?>\n<PubmedArticleSet>\n'
    body += "".join(article + "\n" for article in articles)
    body += delete_block + "</PubmedArticleSet>\n"
    return body.encode("utf-8")


def _write_gz(path: Path, data: bytes) -> Path:
    with gzip.open(path, "wb") as stream:
        stream.write(data)
    return path


class TestContinuationNaming(unittest.TestCase):
    def test_official_2026_boundary(self) -> None:
        self.assertEqual(
            parse_pubmed_filename("pubmed26n1334.xml.gz"), (BASELINE, "26", 1334)
        )
        self.assertEqual(
            parse_pubmed_filename("pubmed26n1335.xml.gz"), (UPDATE, "26", 1335)
        )
        self.assertEqual(UPDATE_START_SEQUENCES["26"], 1335)

    def test_legacy_in_style_updates_are_unchanged(self) -> None:
        self.assertEqual(
            parse_pubmed_filename("pubmed25in0001.xml.gz"), (UPDATE, "25", 1)
        )
        self.assertEqual(
            parse_pubmed_filename("pubmed25n0500.xml.gz"), (BASELINE, "25", 500)
        )

    def test_custom_boundary_map(self) -> None:
        starts = {"27": 2}
        self.assertEqual(
            parse_pubmed_filename("pubmed27n0001.xml.gz", starts), (BASELINE, "27", 1)
        )
        self.assertEqual(
            parse_pubmed_filename("pubmed27n0002.xml.gz", starts), (UPDATE, "27", 2)
        )

    def test_unrecognized_name_still_rejected(self) -> None:
        with self.assertRaises(ValueError):
            parse_pubmed_filename("baseline_dump.xml.gz")

    def test_first_sequence_boundaries(self) -> None:
        self.assertEqual(first_sequence(UPDATE, "26", "n"), 1335)
        self.assertEqual(first_sequence(UPDATE, "25", "in"), 1)
        self.assertEqual(first_sequence(BASELINE, "26", "n"), 1)
        self.assertEqual(first_sequence(UPDATE, "30", "n"), 1)


class TestManifestContinuation(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)
        self.starts = {"26": 3}

    def _source(self, name: str, data: bytes) -> Path:
        return _write_gz(self.root / name, data)

    def test_baseline_then_continuation_updates_sort_and_gap_check(self) -> None:
        paths = [
            self._source("pubmed26n0001.xml.gz", _xml(_article("111", "A", "B"))),
            self._source("pubmed26n0002.xml.gz", _xml(_article("222", "C", "D"))),
            self._source("pubmed26n0003.xml.gz", _xml(_article("333", "E", "F"))),
            self._source("pubmed26n0004.xml.gz", _xml(_article("444", "G", "H"))),
        ]
        manifest = build_source_manifest(paths, update_starts=self.starts)
        self.assertEqual(manifest.rejected, ())
        self.assertEqual(manifest.sequence_gaps, ())
        kinds = [(source.kind, source.sequence) for source in manifest.files]
        self.assertEqual(
            kinds,
            [(BASELINE, 1), (BASELINE, 2), (UPDATE, 3), (UPDATE, 4)],
        )

    def test_internal_gap_in_continuation_is_reported(self) -> None:
        paths = [
            self._source("pubmed26n0001.xml.gz", _xml(_article("111", "A", "B"))),
            self._source("pubmed26n0002.xml.gz", _xml(_article("222", "C", "D"))),
            self._source("pubmed26n0003.xml.gz", _xml(_article("333", "E", "F"))),
            self._source("pubmed26n0005.xml.gz", _xml(_article("555", "I", "J"))),
        ]
        manifest = build_source_manifest(paths, update_starts=self.starts)
        self.assertIn(
            "update release 26: found 5, expected 4", manifest.sequence_gaps
        )

    def test_legacy_updates_keep_expected_start_one(self) -> None:
        paths = [
            self._source("pubmed25n0001.xml.gz", _xml(_article("111", "A", "B"))),
            self._source("pubmed25in0001.xml.gz", _xml(_article("333", "E", "F"))),
            self._source("pubmed25in0002.xml.gz", _xml(_article("444", "G", "H"))),
        ]
        manifest = build_source_manifest(paths)
        self.assertEqual(manifest.sequence_gaps, ())
        self.assertEqual(
            [source.kind for source in manifest.files],
            [BASELINE, UPDATE, UPDATE],
        )


class TestOfficialMd5(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)

    def test_matching_sidecar_verifies(self) -> None:
        data = _xml(_article("111", "A", "B"))
        path = _write_gz(self.root / "pubmed26n0001.xml.gz", data)
        on_disk = hashlib.md5(path.read_bytes()).hexdigest()
        (self.root / "pubmed26n0001.xml.gz.md5").write_text(
            f"{on_disk}  pubmed26n0001.xml.gz\n"
        )
        manifest = build_source_manifest([path])
        self.assertEqual(manifest.rejected, ())
        self.assertTrue(manifest.files[0].md5_ok)
        self.assertEqual(manifest.files[0].md5_expected, on_disk)

    def test_tampered_file_is_rejected_by_sidecar(self) -> None:
        data = _xml(_article("111", "A", "B"))
        path = _write_gz(self.root / "pubmed26n0001.xml.gz", data)
        fake = "0" * 32
        (self.root / "pubmed26n0001.xml.gz.md5").write_text(
            f"{fake}  pubmed26n0001.xml.gz\n"
        )
        manifest = build_source_manifest([path])
        self.assertEqual(manifest.files, ())
        self.assertIn("official md5 mismatch", manifest.rejected[0][1])

    def test_absent_sidecar_leaves_md5_unknown(self) -> None:
        path = _write_gz(self.root / "pubmed26n0001.xml.gz", _xml(_article("1", "A", "B")))
        manifest = build_source_manifest([path])
        self.assertIsNone(manifest.files[0].md5_ok)
        self.assertIsNone(manifest.files[0].md5_expected)

    def test_sidecar_listing_other_file_is_ignored(self) -> None:
        path = _write_gz(self.root / "pubmed26n0001.xml.gz", _xml(_article("1", "A", "B")))
        (self.root / "pubmed26n0001.xml.gz.md5").write_text(
            f"{'a' * 32}  some_other_file.xml.gz\n"
        )
        manifest = build_source_manifest([path])
        self.assertEqual(manifest.rejected, ())
        self.assertIsNone(manifest.files[0].md5_ok)

    def test_verify_md5_disabled_skips_sidecar(self) -> None:
        data = _xml(_article("111", "A", "B"))
        path = _write_gz(self.root / "pubmed26n0001.xml.gz", data)
        (self.root / "pubmed26n0001.xml.gz.md5").write_text(
            f"{'0' * 32}  pubmed26n0001.xml.gz\n"
        )
        manifest = build_source_manifest([path], verify_md5=False)
        self.assertEqual(manifest.rejected, ())
        self.assertIsNone(manifest.files[0].md5_ok)


class CoordinatorContinuationBase(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)
        self.store = SnapshotStore(self.root / "store")
        self.starts = {"26": 3}

    def _source(self, name: str, data: bytes) -> Path:
        return _write_gz(self.root / name, data)


class TestCoordinatorContinuation(CoordinatorContinuationBase):
    def test_2026_style_feed_applies_end_to_end(self) -> None:
        baseline_a = self._source(
            "pubmed26n0001.xml.gz", _xml(_article("111", "Heart failure", "Therapy."))
        )
        baseline_b = self._source(
            "pubmed26n0002.xml.gz", _xml(_article("222", "Oncology", "Markers."))
        )
        result = run_ingestion(
            self.store, [baseline_a, baseline_b], update_starts=self.starts
        )
        self.assertTrue(result.promoted)
        self.assertEqual(result.mode, "fresh")
        self.assertEqual(result.docs_count, 2)

        update = self._source(
            "pubmed26n0003.xml.gz",
            _xml(
                _article("111", "Heart failure revised", "Updated protocol."),
                _article("333", "Immunotherapy", "Inhibitors."),
                deletes=("222",),
            ),
        )
        result = run_ingestion(self.store, [update], update_starts=self.starts)
        self.assertEqual(result.mode, "incremental")
        self.assertEqual(result.records["new"], 1)
        self.assertEqual(result.records["revised"], 1)
        self.assertEqual(result.records["deleted"], 1)

    def test_missing_continuation_sequence_aborts(self) -> None:
        baseline_a = self._source(
            "pubmed26n0001.xml.gz", _xml(_article("111", "A", "B"))
        )
        run_ingestion(self.store, [baseline_a], update_starts=self.starts)
        skipped = self._source(
            "pubmed26n0004.xml.gz", _xml(_article("555", "E", "F"))
        )
        with self.assertRaises(IngestAbortedError) as context:
            run_ingestion(self.store, [skipped], update_starts=self.starts)
        self.assertIn("missing update release 26 sequence 3", str(context.exception))

    def test_md5_mismatch_aborts_before_staging(self) -> None:
        data = _xml(_article("111", "A", "B"))
        path = _write_gz(self.root / "pubmed26n0001.xml.gz", data)
        (self.root / "pubmed26n0001.xml.gz.md5").write_text(
            f"{'0' * 32}  pubmed26n0001.xml.gz\n"
        )
        with self.assertRaises(IngestAbortedError) as context:
            run_ingestion(self.store, [path], update_starts=self.starts)
        self.assertIn("official md5 mismatch", str(context.exception))


if __name__ == "__main__":
    unittest.main()

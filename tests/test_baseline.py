"""Offline tests for the metadata-only NLM baseline identity recorder."""
from __future__ import annotations

import unittest
from unittest.mock import patch

from spark.baseline import _http_get, _parse_listing, _parse_md5, build_baseline_manifest
from spark.config import load_settings

LISTING_HTML = """<!DOCTYPE HTML PUBLIC "-//W3C//DTD HTML 3.2 Final//EN">
<html><head><title>Index of /pubmed/baseline</title></head><body>
<h1>Index of /pubmed/baseline</h1>
<pre><a href="/pubmed/">Parent Directory</a>                              -
<a href="README.txt">README.txt</a>               2026-01-30 09:54  4.5K
<a href="pubmed26n0001.xml.gz">pubmed26n0001.xml.gz</a>     2026-01-29 14:48   19M
<a href="pubmed26n0001.xml.gz.md5">pubmed26n0001.xml.gz.md5</a> 2026-01-29 14:48   60
<a href="pubmed26n0002.xml.gz">pubmed26n0002.xml.gz</a>     2026-01-29 14:48   17M
<a href="pubmed25n0001.xml.gz">pubmed25n0001.xml.gz</a>     2025-01-30 12:00   18M
<a href="pubmed25n0002.xml.gz">pubmed25n0002.xml.gz</a>     2025-01-30 12:00   18M
</pre></body></html>
"""

SAMPLE_MD5 = "d41d8cd98f00b204e9800998ecf8427e"


def _fake_fetch(url: str) -> bytes:
    if url.endswith("/"):
        return LISTING_HTML.encode()
    if url.endswith(".md5"):
        name = url.rsplit("/", 1)[-1][:-4]
        return f"MD5({name})= {SAMPLE_MD5}\n".encode()
    if url.endswith("README.txt"):
        return b"PubMed baseline README\n"
    raise AssertionError(f"unexpected fetch {url}")


class TestListingParsing(unittest.TestCase):
    def test_listing_groups_artifacts_by_release_year(self) -> None:
        years = _parse_listing(LISTING_HTML)
        self.assertEqual(sorted(years), ["25", "26"])
        self.assertEqual(list(years["26"]), [1, 2])
        self.assertEqual(years["26"][1]["file"], "pubmed26n0001.xml.gz")
        self.assertEqual(years["26"][1]["listing_size_label"], "19M")
        self.assertEqual(years["26"][1]["listing_last_modified"], "2026-01-29")

    def test_duplicate_artifact_number_fails_closed(self) -> None:
        duplicate = LISTING_HTML.replace(
            '<a href="pubmed26n0002.xml.gz">pubmed26n0002.xml.gz</a>',
            '<a href="pubmed26n0001.xml.gz">pubmed26n0001.xml.gz</a>',
        )
        with self.assertRaisesRegex(ValueError, "duplicate artifact number"):
            _parse_listing(duplicate)

    def test_empty_listing_fails_closed(self) -> None:
        with self.assertRaisesRegex(ValueError, "no PubMed artifacts"):
            _parse_listing("<html><body><pre></pre></body></html>")


class TestMd5SidecarParsing(unittest.TestCase):
    def test_bsd_style_sidecar_is_parsed(self) -> None:
        raw = f"MD5(pubmed26n0001.xml.gz)= {SAMPLE_MD5}\n".encode()
        self.assertEqual(_parse_md5(raw, "pubmed26n0001.xml.gz"), SAMPLE_MD5)

    def test_gnu_style_sidecar_is_parsed(self) -> None:
        raw = f"{SAMPLE_MD5}  pubmed26n0001.xml.gz\n".encode()
        self.assertEqual(_parse_md5(raw, "pubmed26n0001.xml.gz"), SAMPLE_MD5)

    def test_name_mismatch_fails_closed(self) -> None:
        raw = f"MD5(pubmed26n0002.xml.gz)= {SAMPLE_MD5}\n".encode()
        with self.assertRaisesRegex(ValueError, "names"):
            _parse_md5(raw, "pubmed26n0001.xml.gz")

    def test_malformed_sidecar_fails_closed(self) -> None:
        with self.assertRaisesRegex(ValueError, "malformed"):
            _parse_md5(b"not-a-digest\n", "pubmed26n0001.xml.gz")


class TestBaselineManifestBuilding(unittest.TestCase):
    def test_manifest_records_release_identity_without_downloading_artifacts(self) -> None:
        manifest = build_baseline_manifest(year=2026, md5_sample_count=2, fetch=_fake_fetch)
        self.assertEqual(manifest["baseline_release"], "pubmed26")
        self.assertEqual(manifest["release_year"], 2026)
        self.assertEqual(manifest["artifact_count"], 2)
        self.assertTrue(manifest["numbering_contiguous"])
        self.assertEqual(len(manifest["published_md5_samples"]), 2)
        self.assertEqual(manifest["published_md5_samples"][0]["file"], "pubmed26n0001.xml.gz")
        self.assertEqual(manifest["readme"]["size_bytes"], len(b"PubMed baseline README\n"))
        self.assertTrue(manifest["retrieved_at_utc"].endswith("Z"))
        self.assertEqual(manifest["local_verification"]["status"], "pending_import")

    def test_auto_detect_picks_the_newest_release_group(self) -> None:
        manifest = build_baseline_manifest(fetch=_fake_fetch)
        self.assertEqual(manifest["baseline_release"], "pubmed26")

    def test_unknown_release_year_fails_closed(self) -> None:
        with self.assertRaisesRegex(ValueError, "no pubmed24"):
            build_baseline_manifest(year=2024, fetch=_fake_fetch)

    def test_non_contiguous_numbering_is_recorded_not_hidden(self) -> None:
        html = LISTING_HTML.replace("pubmed26n0002.xml.gz", "pubmed26n0003.xml.gz")

        def fetch(url: str) -> bytes:
            if url.endswith("/"):
                return html.encode()
            if url.endswith(".md5"):
                name = url.rsplit("/", 1)[-1][:-4]
                return f"MD5({name})= {SAMPLE_MD5}\n".encode()
            return b"PubMed baseline README\n"

        manifest = build_baseline_manifest(year=2026, fetch=fetch)
        self.assertFalse(manifest["numbering_contiguous"])

    def test_md5_sample_count_is_bounded(self) -> None:
        with self.assertRaisesRegex(ValueError, "md5_sample_count"):
            build_baseline_manifest(fetch=_fake_fetch, md5_sample_count=0)

    def test_invalid_year_fails_closed(self) -> None:
        with self.assertRaisesRegex(ValueError, "full calendar year"):
            build_baseline_manifest(year=26, fetch=_fake_fetch)


class TestBaselineSettings(unittest.TestCase):
    def test_baseline_base_override_is_https_only(self) -> None:
        settings = load_settings(
            {"SPARK_BASELINE_BASE": "https://mirror.example.com/pubmed/baseline/"}
        )
        self.assertTrue(settings.baseline_base.endswith("/pubmed/baseline/"))
        with self.assertRaisesRegex(ValueError, "HTTPS"):
            load_settings({"SPARK_BASELINE_BASE": "http://mirror.example.com/pubmed/baseline/"})

    def test_baseline_timeout_is_bounded(self) -> None:
        with self.assertRaises(ValueError):
            load_settings({"SPARK_BASELINE_TIMEOUT_SECONDS": "0.5"})
        settings = load_settings({})
        self.assertEqual(settings.baseline_timeout_seconds, 30.0)


class TestBaselineHttpSafety(unittest.TestCase):
    def test_http_get_uses_shared_origin_pinned_transport(self) -> None:
        class Response:
            def __enter__(self):
                return self
            def __exit__(self, exc_type, exc, traceback):
                return False
            def read(self, amount):
                return b"metadata"

        with patch("spark.baseline.safe_open", return_value=Response()) as opener:
            result = _http_get(
                "https://ftp.ncbi.nlm.nih.gov/pubmed/baseline/README.txt",
                timeout=12,
                max_response_bytes=100,
                trusted_host="ftp.ncbi.nlm.nih.gov",
            )
        self.assertEqual(result, b"metadata")
        self.assertEqual(opener.call_args.kwargs["trusted_host"], "ftp.ncbi.nlm.nih.gov")
        self.assertEqual(opener.call_args.kwargs["timeout"], 12)
if __name__ == "__main__":
    unittest.main()

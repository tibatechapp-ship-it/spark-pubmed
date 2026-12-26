"""Metadata-only identity recording for the official NLM PubMed baseline.

This module never downloads a corpus artifact. It reads the public FTP-over-
HTTPS directory listing plus the published per-file MD5 sidecars, and records
the release identity required by docs/E0_EVALUATION_PROTOCOL.md section 5.
Exact byte sizes and local checksums are deliberately left to the import run,
which is the only step allowed to fetch corpus bytes.
"""
from __future__ import annotations

import hashlib
import re
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any
from urllib.error import URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from spark.config import load_settings

README_NAME = "README.txt"
DEFAULT_MD5_SAMPLE_COUNT = 3
MAX_MD5_SAMPLE_COUNT = 10
MAX_BASELINE_RESPONSE_BYTES = 8 * 1024 * 1024
USER_AGENT = "spark-retrieval/0.1 (metadata-only baseline identity)"

ARTIFACT_LINE_PATTERN = re.compile(
    r'<a href="(?P<name>pubmed(?P<year>\d{2})n(?P<number>\d{4,5})\.xml\.gz)">[^<]*</a>'
    r"(?P<tail>[^\n<]*)"
)
# NCBI publishes sidecars in BSD md5 style; the GNU md5sum style is accepted too.
BSD_MD5_PATTERN = re.compile(
    r"^MD5\((?P<name>[^)]+)\)\s*=\s*(?P<digest>[0-9a-fA-F]{32})\s*$"
)
GNU_MD5_PATTERN = re.compile(r"^(?P<digest>[0-9a-fA-F]{32})\s+\*?(?P<name>\S+)\s*$")

Fetcher = Callable[[str], bytes]


def _http_get(
    url: str,
    *,
    timeout: float,
    max_response_bytes: int = MAX_BASELINE_RESPONSE_BYTES,
    trusted_host: str,
) -> bytes:
    request = Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urlopen(request, timeout=timeout) as response:
            final_url = urlparse(response.geturl())
            if final_url.scheme != "https" or final_url.hostname != trusted_host:
                raise ValueError("baseline endpoint redirected outside the trusted HTTPS origin")
            raw = response.read(max_response_bytes + 1)
    except URLError as exc:
        raise RuntimeError(f"baseline request failed: {exc}") from exc
    if len(raw) > max_response_bytes:
        raise ValueError(f"baseline response exceeded the {max_response_bytes} byte safety limit")
    return raw


def _parse_listing(html: str) -> dict[str, dict[int, dict[str, str]]]:
    """Parse the NCBI directory listing into per-release artifact tables.

    The listing reports approximate size labels and modification timestamps;
    they are recorded as listing labels, never as exact artifact byte sizes.
    """
    years: dict[str, dict[int, dict[str, str]]] = {}
    for match in ARTIFACT_LINE_PATTERN.finditer(html):
        name = match.group("name")
        year = match.group("year")
        number = int(match.group("number"))
        parts = " ".join(match.group("tail").split()).split()
        entry = {
            "file": name,
            "listing_last_modified": parts[0] if parts else "",
            "listing_size_label": parts[-1] if len(parts) >= 2 else "",
        }
        years.setdefault(year, {})[number] = entry
    if not years:
        raise ValueError("baseline listing contained no PubMed artifacts")
    return years


def _parse_md5(raw: bytes, expected_name: str) -> str:
    text = raw.decode("utf-8").strip()
    match = BSD_MD5_PATTERN.match(text) or GNU_MD5_PATTERN.match(text)
    if match is None:
        raise ValueError(f"published MD5 sidecar for {expected_name} is malformed")
    if match.group("name") != expected_name:
        raise ValueError(
            f"published MD5 sidecar names {match.group('name')!r}, expected {expected_name!r}"
        )
    return match.group("digest").lower()


def build_baseline_manifest(
    *,
    year: int | None = None,
    md5_sample_count: int = DEFAULT_MD5_SAMPLE_COUNT,
    timeout: float | None = None,
    max_response_bytes: int = MAX_BASELINE_RESPONSE_BYTES,
    fetch: Fetcher | None = None,
) -> dict[str, Any]:
    """Record the official baseline release identity without downloading artifacts.

    ``fetch`` is injectable for offline tests; production uses a bounded HTTPS
    reader pinned to the configured baseline origin. ``year`` selects a release
    such as 2026 -> pubmed26; ``None`` auto-detects the newest listing group.
    """
    if not 0 < md5_sample_count <= MAX_MD5_SAMPLE_COUNT:
        raise ValueError(f"md5_sample_count must be between 1 and {MAX_MD5_SAMPLE_COUNT}")
    if year is not None and not 2000 <= year <= 2099:
        raise ValueError("year must be a full calendar year such as 2026")
    settings = load_settings()
    base_url = settings.baseline_base.rstrip("/") + "/"
    trusted_host = urlparse(base_url).hostname or ""
    effective_timeout = settings.baseline_timeout_seconds if timeout is None else timeout

    def default_fetch(url: str) -> bytes:
        return _http_get(
            url,
            timeout=effective_timeout,
            max_response_bytes=max_response_bytes,
            trusted_host=trusted_host,
        )

    fetcher: Fetcher = fetch if fetch is not None else default_fetch

    listing_text = fetcher(base_url).decode("utf-8", errors="replace")
    years = _parse_listing(listing_text)
    selected = f"{year % 100:02d}" if year is not None else max(years)
    if selected not in years:
        raise ValueError(f"baseline listing contains no pubmed{selected} artifacts")
    numbers = sorted(years[selected])
    artifacts = [years[selected][number] for number in numbers]

    md5_samples: list[dict[str, str]] = []
    for artifact in artifacts[:md5_sample_count]:
        name = artifact["file"]
        sidecar_url = f"{base_url}{name}.md5"
        md5_samples.append(
            {"file": name, "md5": _parse_md5(fetcher(sidecar_url), name), "source_url": sidecar_url}
        )

    readme_url = f"{base_url}{README_NAME}"
    readme_bytes = fetcher(readme_url)

    return {
        "schema": "spark.baseline-manifest/v1",
        "tool": "spark baseline-manifest",
        "baseline_release": f"pubmed{selected}",
        "release_year": 2000 + int(selected),
        "listing_url": base_url,
        "retrieved_at_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "artifact_count": len(artifacts),
        "file_number_range": {"first": numbers[0], "last": numbers[-1]},
        "numbering_contiguous": numbers == list(range(numbers[0], numbers[-1] + 1)),
        "artifacts_preview": artifacts[:5] + artifacts[-5:] if len(artifacts) > 10 else artifacts,
        "published_md5_samples": md5_samples,
        "readme": {
            "url": readme_url,
            "size_bytes": len(readme_bytes),
            "sha256": hashlib.sha256(readme_bytes).hexdigest(),
        },
        "local_verification": {
            "status": "pending_import",
            "note": (
                "Metadata-only record: no corpus bytes were downloaded. Listing sizes are "
                "approximate labels. The baseline import run must record exact byte sizes, "
                "per-artifact published MD5 values and local SHA-256 checksums."
            ),
        },
    }

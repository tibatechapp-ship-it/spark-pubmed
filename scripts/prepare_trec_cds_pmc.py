"""Acquire and verify the official TREC CDS 2015 PMC text snapshot.

The four archives are the organizers' January 21, 2014 collection, not a
PubMed baseline. This tool downloads only the text bundles (not the ~2 TB
media collection), resumes interrupted transfers when the origin supports
HTTP Range, and verifies the extracted PMCID set against the organizers'
published pmcid.list.txt. It does not import data into SPARK.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import sys
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path, PurePosixPath
from typing import Any

from spark.xml_guard import guard

# Sibling module holding the pinned collection identity shared by the three
# TREC PMC tools; bootstrapped because the scripts run as plain files.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from trec_cds_pmc_contract import (  # noqa: E402
    BUNDLE_BASE,
    BUNDLES,
    COLLECTION_NAME,
    COLLECTION_URL,
    EXPECTED_ARTICLES,
    EXPECTED_VALID_PMCIDS,
    KNOWN_OFFICIAL_LIST_SHA256,
    MANIFEST_SCHEMA,
    SNAPSHOT_DATE,
    TRUSTED_HOSTS,
    is_numeric_pmcid,
)

USER_AGENT = "SPARK-TREC-CDS-corpus-preparer/1.0"
MAX_NXML_BYTES = 128 * 1024 * 1024
PMC_ID_RE = re.compile(r"^(?:PMC)?([0-9]+)$", re.IGNORECASE)


class CollectionError(RuntimeError):
    """Raised when the official snapshot cannot be acquired or verified."""


class MalformedNxmlError(CollectionError):
    """An official member that is not well-formed XML.

    The organizers' archives contain such members. They stay documents of the
    collection: the verifier counts and lists them instead of refusing the
    archive, and the importer indexes them with no searchable text. Unsafe
    input (entity declarations, unsafe paths) is NOT covered by this class
    and still fails closed.
    """


class _TrustedRedirect(urllib.request.HTTPRedirectHandler):
    """Refuse redirects that leave HTTPS or the organizers' published hosts."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        target = urllib.parse.urlsplit(newurl)
        if (
            target.scheme != "https"
            or target.username is not None
            or target.port not in (None, 443)
            or (target.hostname or "").lower() not in TRUSTED_HOSTS
        ):
            raise CollectionError(f"refusing redirect to an untrusted origin: {newurl}")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


_OPENER = urllib.request.build_opener(_TrustedRedirect())


def _request(url: str, *, method: str = "GET", headers: dict[str, str] | None = None):
    target = urllib.parse.urlsplit(url)
    host = (target.hostname or "").lower()
    if (
        target.scheme != "https"
        or target.username is not None
        or target.port not in (None, 443)
        or host not in TRUSTED_HOSTS
    ):
        raise CollectionError(f"URL is outside the trusted official origins: {url}")
    request_headers = {"User-Agent": USER_AGENT, **(headers or {})}
    return _OPENER.open(
        urllib.request.Request(url, headers=request_headers, method=method),
        timeout=60,
    )


def _parse_official_pmcids(payload: bytes) -> set[str]:
    if len(payload) > 64 * 1024 * 1024:
        raise CollectionError("official PMCID list exceeded 64 MiB safety limit")
    identifiers: set[str] = set()
    try:
        lines = payload.decode("utf-8-sig").splitlines()
    except UnicodeDecodeError as exc:
        raise CollectionError("official PMCID list is not valid UTF-8") from exc
    for line_number, raw in enumerate(lines, 1):
        value = raw.strip()
        if value.upper().startswith("PMC"):
            value = value[3:]
        if not value:
            continue
        if not is_numeric_pmcid(value):
            raise CollectionError(f"invalid PMCID at official list line {line_number}: {raw!r}")
        if value in identifiers:
            raise CollectionError(f"duplicate PMCID in official list at line {line_number}: {value}")
        identifiers.add(value)
    if not identifiers:
        raise CollectionError("official PMCID list was empty")
    return identifiers


def load_official_pmcids(url: str = COLLECTION_URL) -> set[str]:
    with _request(url) as response:
        payload = response.read(64 * 1024 * 1024 + 1)
    return _parse_official_pmcids(payload)


def _remote_metadata(url: str) -> dict[str, Any]:
    with _request(url, method="HEAD") as response:
        length = response.headers.get("Content-Length")
        if not length or not length.isdigit():
            raise CollectionError(f"origin did not provide Content-Length for {url}")
        return {
            "url": url,
            "resolved_url": response.geturl(),
            "content_length": int(length),
            "etag": response.headers.get("ETag", ""),
            "last_modified": response.headers.get("Last-Modified", ""),
            "accept_ranges": response.headers.get("Accept-Ranges", "").lower() == "bytes",
        }


def download_resumable(url: str, destination: Path) -> dict[str, Any]:
    """Download atomically; resume a partial file only with a validated 206."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    part = destination.with_name(destination.name + ".part")
    metadata = _remote_metadata(url)
    expected = metadata["content_length"]
    if destination.exists():
        if destination.stat().st_size == expected:
            return {**metadata, "bytes": expected, "resumed": False, "already_present": True}
        raise CollectionError(
            f"existing file has unexpected size: {destination} "
            f"({destination.stat().st_size} != {expected}); move it aside explicitly"
        )

    offset = part.stat().st_size if part.exists() else 0
    if offset == expected:
        digest = _sha256_file(part)
        part.replace(destination)
        return {
            **metadata,
            "bytes": expected,
            "sha256": digest,
            "resumed": True,
            "already_present": False,
        }
    headers: dict[str, str] = {}
    if (
        offset
        and metadata["accept_ranges"]
        and (metadata["etag"] or metadata["last_modified"])
        and offset < expected
    ):
        headers["Range"] = f"bytes={offset}-"
        headers["If-Range"] = metadata["etag"] or metadata["last_modified"]
    elif offset:
        part.unlink()
        offset = 0

    try:
        response = _request(url, headers=headers)
    except urllib.error.HTTPError as exc:
        if exc.code == 416 and offset == expected:
            response = None
        else:
            with exc:  # close the error body before giving up on this bundle
                raise CollectionError(
                    f"download failed for {url}: HTTP {exc.code}"
                ) from exc

    if response is not None:
        status = getattr(response, "status", response.getcode())
        if offset and status == 206:
            content_range = response.headers.get("Content-Range", "")
            match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", content_range)
            if (
                match is None
                or int(match.group(1)) != offset
                or int(match.group(2)) != expected - 1
                or int(match.group(3)) != expected
            ):
                response.close()
                raise CollectionError(
                    "server returned an incomplete or inconsistent Content-Range for resume"
                )
            mode = "ab"
        else:
            if status != 200:
                response.close()
                raise CollectionError(f"unexpected HTTP status {status} for {url}")
            mode = "wb"
            offset = 0
        written = offset
        try:
            with response, part.open(mode) as output:
                while chunk := response.read(8 * 1024 * 1024):
                    output.write(chunk)
                    written += len(chunk)
                    if written > expected:
                        raise CollectionError(f"download exceeded advertised size: {url}")
                output.flush()
            if written != expected:
                raise CollectionError(
                    f"incomplete download for {url}: {written} of {expected} bytes"
                )
        except Exception:
            # Keep the partial file for a later safe Range resume.
            raise

    if part.stat().st_size != expected:
        raise CollectionError(f"partial file size mismatch for {url}")
    digest = hashlib.sha256()
    with part.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    part.replace(destination)
    return {
        **metadata,
        "bytes": expected,
        "sha256": digest.hexdigest(),
        "resumed": bool(offset),
        "already_present": False,
    }


def _pmcid_from_nxml(stream, member_name: str) -> str:
    member = PurePosixPath(member_name)
    if member.is_absolute() or ".." in member.parts:
        raise CollectionError(f"unsafe archive member path: {member_name}")
    if member.suffix.lower() != ".nxml" or not is_numeric_pmcid(member.stem):
        raise CollectionError(f"unexpected NXML filename in official bundle: {member_name}")
    try:
        with guard(stream) as safe_stream:
            root = ET.parse(safe_stream).getroot()
    except ValueError as exc:  # spark.xml_guard: entity declarations etc.
        raise CollectionError(f"unsafe NXML document: {member_name}: {exc}") from exc
    except ET.ParseError as exc:
        raise MalformedNxmlError(
            f"malformed NXML document: {member_name}: {exc}"
        ) from exc
    found = []
    for node in root.iter():
        if node.tag.rsplit("}", 1)[-1] == "article-id":
            kind = (node.attrib.get("pub-id-type") or "").lower()
            if kind in {"pmc", "pmcid"} and (node.text or "").strip():
                match = PMC_ID_RE.fullmatch((node.text or "").strip())
                if match:
                    found.append(match.group(1))
    if len(set(found)) != 1:
        raise CollectionError(
            f"{member_name} must contain exactly one consistent PMCID; found {found!r}"
        )
    # The organizers' archive is the document authority: the member is named
    # after the PMCID the collection and qrels cite. The embedded identifier
    # is checked for existence and uniqueness, but is NOT required to match
    # the filename: the official bundles contain members whose article text
    # carries another (also valid) PMCID (measured: 105 of 200,000 in
    # pmc-text-00). Such members are counted and listed, never rejected.
    return member.stem, found[0]


def verify_bundle(path: Path) -> tuple[dict[str, Any], set[str]]:
    identifiers: set[str] = set()
    nxml_count = 0
    duplicate_ids: set[str] = set()
    mismatches: list[dict[str, str]] = []
    embedded_seen: set[str] = set()
    embedded_collisions: set[str] = set()
    malformed: list[dict[str, str]] = []
    try:
        with tarfile.open(path, mode="r:gz") as archive:
            for member in archive:
                if member.isdir():
                    continue
                if not member.isfile():
                    raise CollectionError(f"non-regular archive member rejected: {member.name}")
                if member.size > MAX_NXML_BYTES:
                    raise CollectionError(f"archive member exceeds safety limit: {member.name}")
                if not member.name.lower().endswith(".nxml"):
                    continue
                extracted = archive.extractfile(member)
                if extracted is None:
                    raise CollectionError(f"cannot read archive member: {member.name}")
                try:
                    with extracted:
                        identifier, embedded = _pmcid_from_nxml(extracted, member.name)
                except MalformedNxmlError as exc:
                    # Not well-formed XML: still a document of the collection,
                    # keyed by filename, indexed later with no searchable text.
                    malformed.append({
                        "member": member.name,
                        "pmcid": PurePosixPath(member.name).stem,
                        "error": str(exc).split(": ", 2)[-1],
                    })
                    identifier, embedded = PurePosixPath(member.name).stem, ""
                nxml_count += 1
                if identifier in identifiers:
                    duplicate_ids.add(identifier)
                identifiers.add(identifier)
                if embedded == "":
                    pass  # malformed member: nothing to compare
                elif embedded != identifier:
                    mismatches.append(
                        {"member": member.name, "pmcid": identifier, "embedded_pmcid": embedded}
                    )
                if embedded:
                    if embedded in embedded_seen:
                        embedded_collisions.add(embedded)
                    embedded_seen.add(embedded)
    except (tarfile.TarError, OSError) as exc:
        raise CollectionError(f"invalid or unreadable tar.gz bundle {path}: {exc}") from exc

    if duplicate_ids:
        raise CollectionError(
            f"duplicate PMCIDs inside {path.name}: {len(duplicate_ids)}"
        )
    return ({
        "file": path.name,
        "archive_bytes": path.stat().st_size,
        "archive_sha256": _sha256_file(path),
        "nxml_members": nxml_count,
        "unique_pmcids": len(identifiers),
        "duplicate_pmcids": sorted(duplicate_ids),
        "document_key": "archive member filename PMCID; embedded PMCID is recorded, not matched",
        "embedded_pmcid_mismatches": len(mismatches),
        "embedded_pmcid_mismatch_members": mismatches,
        "embedded_pmcid_collisions": len(embedded_collisions),
        "malformed_members": len(malformed),
        "malformed_member_list": malformed,
    }, identifiers)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def prepare(output: Path, *, download: bool, verify_only: bool = False) -> dict[str, Any]:
    output.mkdir(parents=True, exist_ok=True)
    manifest_path = output / "trec-cds-2015-pmc-manifest.json"
    list_path = output / "pmcid.list.txt"
    if verify_only:
        if not manifest_path.is_file() or not list_path.is_file():
            raise CollectionError(
                "--verify-only requires the saved manifest and pmcid.list.txt from acquisition"
            )
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise CollectionError("saved TREC PMC manifest is invalid JSON") from exc
        if (
            manifest.get("schema") != MANIFEST_SCHEMA
            or manifest.get("snapshot_date") != SNAPSHOT_DATE
            or manifest.get("official_document_count") != EXPECTED_ARTICLES
            or manifest.get("official_valid_pmcids") != EXPECTED_VALID_PMCIDS
            or manifest.get("verification") != "passed"
        ):
            raise CollectionError("saved TREC PMC manifest has an invalid collection identity")
        list_bytes = list_path.read_bytes()
        actual_list_hash = hashlib.sha256(list_bytes).hexdigest()
        if actual_list_hash != manifest.get("official_pmcid_list_sha256"):
            raise CollectionError("saved official PMCID inventory hash does not match manifest")
    else:
        with _request(COLLECTION_URL) as response:
            list_bytes = response.read(64 * 1024 * 1024 + 1)
        manifest = {
            "schema": MANIFEST_SCHEMA,
            "collection": COLLECTION_NAME,
            "snapshot_date": SNAPSHOT_DATE,
            "official_document_count": EXPECTED_ARTICLES,
            "official_valid_pmcids": EXPECTED_VALID_PMCIDS,
            "official_pmcid_list_url": COLLECTION_URL,
            "official_pmcid_list_sha256": "",
            "bundles": [],
            "verification": "incomplete",
            "note": "PMCIDs are the retrieval identifiers; do not remap qrels to PMID.",
        }
    manifest["bundles"] = []
    manifest["verification"] = "incomplete"
    official_ids = _parse_official_pmcids(list_bytes)
    if len(official_ids) != EXPECTED_VALID_PMCIDS:
        raise CollectionError(
            f"official valid-PMCID list changed: expected {EXPECTED_VALID_PMCIDS}, "
            f"received {len(official_ids)}; do not silently update the benchmark"
        )
    list_sha256 = hashlib.sha256(list_bytes).hexdigest()
    if list_sha256 != KNOWN_OFFICIAL_LIST_SHA256:
        raise CollectionError(
            "official PMCID list content differs from the pinned inventory "
            f"(sha256 {list_sha256} != {KNOWN_OFFICIAL_LIST_SHA256}); "
            "re-verify the organizers' source before changing the pin"
        )
    if download:
        required_bytes = sum(
            _remote_metadata(BUNDLE_BASE + name)["content_length"]
            for name in BUNDLES
            if not (output / name).is_file()
        )
        free_bytes = shutil.disk_usage(output).free
        if free_bytes < required_bytes:
            raise CollectionError(
                f"insufficient free space for remaining compressed bundles: "
                f"need {required_bytes} bytes, have {free_bytes}; run --preflight "
                "and provide a larger volume"
            )

    # Retain the exact organizer list used for this verification after all checks pass.
    manifest["official_pmcid_list_sha256"] = list_sha256

    all_identifiers: set[str] = set()
    duplicate_across_bundles: set[str] = set()
    for filename in BUNDLES:
        path = output / filename
        if download and not verify_only:
            transfer = download_resumable(BUNDLE_BASE + filename, path)
        elif path.exists():
            transfer = {
                "url": BUNDLE_BASE + filename,
                "bytes": path.stat().st_size,
                "already_present": True,
            }
        else:
            raise CollectionError(f"bundle missing; rerun with --download: {path}")
        verified, bundle_ids = verify_bundle(path)
        duplicate_across_bundles.update(all_identifiers & bundle_ids)
        all_identifiers.update(bundle_ids)
        manifest["bundles"].append({**transfer, **verified})

    # pmcid.list.txt is the organizers' list of *valid* PMCIDs. Every archive
    # document must be in it, and the article union must equal the pinned
    # archive size exactly (733,328, measured; the organizers' page quotes an
    # older 733,138). The difference, if any, is reported, never hidden.
    unexpected = all_identifiers - official_ids
    if unexpected:
        raise CollectionError(
            f"archive documents outside the organizers' valid-PMCID list: {len(unexpected)}"
        )
    if len(all_identifiers) != EXPECTED_ARTICLES:
        raise CollectionError(
            f"combined article count mismatch: archives hold {len(all_identifiers)}, "
            f"pinned archive size is {EXPECTED_ARTICLES}; do not silently update the benchmark"
        )
    if duplicate_across_bundles:
        raise CollectionError(
            f"duplicate PMCIDs across bundles: {len(duplicate_across_bundles)}"
        )

    list_temporary = list_path.with_suffix(".txt.tmp")
    list_temporary.write_bytes(list_bytes)
    list_temporary.replace(list_path)
    manifest["verification"] = "passed"
    manifest["unique_pmcids_verified"] = len(all_identifiers)
    manifest["valid_pmcids_without_article"] = len(official_ids - all_identifiers)
    manifest["embedded_pmcid_mismatch_members_total"] = sum(
        item.get("embedded_pmcid_mismatches", 0) for item in manifest["bundles"]
    )
    manifest["malformed_members_total"] = sum(
        item.get("malformed_members", 0) for item in manifest["bundles"]
    )
    manifest["verified_at_utc_epoch"] = int(time.time())
    target = output / "trec-cds-2015-pmc-manifest.json"
    temporary = target.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(target)
    return manifest


def preflight(output: Path) -> dict[str, Any]:
    output.mkdir(parents=True, exist_ok=True)
    free_bytes = shutil.disk_usage(output).free
    bundles = [_remote_metadata(BUNDLE_BASE + name) for name in BUNDLES]
    total_bytes = sum(item["content_length"] for item in bundles)
    return {
        "collection": COLLECTION_NAME,
        "snapshot_date": SNAPSHOT_DATE,
        "expected_articles": EXPECTED_ARTICLES,
        "expected_valid_pmcids": EXPECTED_VALID_PMCIDS,
        "bundle_count": len(bundles),
        "compressed_bytes_total": total_bytes,
        "compressed_gib_total": round(total_bytes / (1024 ** 3), 2),
        "free_bytes": free_bytes,
        "free_gib": round(free_bytes / (1024 ** 3), 2),
        "enough_for_download_only": free_bytes >= total_bytes,
        "bundles": bundles,
        "warning": (
            "This checks space for archive downloads only; it does not certify "
            "space for extraction, indexing, snapshots, or evaluation artifacts."
        ),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("data/trec-cds-2015-pmc"))
    parser.add_argument("--preflight", action="store_true", help="check remote sizes and local free space only")
    parser.add_argument("--download", action="store_true", help="download the four official text bundles")
    parser.add_argument("--verify-only", action="store_true", help="verify already downloaded bundles")
    args = parser.parse_args(argv)
    if sum((args.preflight, args.download, args.verify_only)) > 1:
        parser.error("--preflight, --download, and --verify-only are mutually exclusive")
    try:
        result = preflight(args.output) if args.preflight else prepare(
            args.output, download=args.download, verify_only=args.verify_only
        )
    except (CollectionError, OSError, urllib.error.URLError) as exc:
        parser.exit(2, f"error: {exc}\n")
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0



if __name__ == "__main__":
    raise SystemExit(main())

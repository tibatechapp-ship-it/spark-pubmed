"""Streaming PubMed XML ingestion using the Python standard library."""
from __future__ import annotations

import gzip
import hashlib
import json
import sqlite3
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import BinaryIO

# Real PubMed baseline files decompress to roughly 0.1-1.5 GB, so the default
# cap leaves generous headroom while still failing closed on decompression
# bombs before they can exhaust CPU or disk-backed scratch space.
DEFAULT_MAX_DECOMPRESSED_BYTES = 8 * 1024 * 1024 * 1024


class _CappedStream:
    """Fail closed once the decompressed byte count exceeds a safety cap."""

    def __init__(self, stream: BinaryIO, max_bytes: int) -> None:
        self._stream = stream
        self._remaining = max_bytes

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0:
            size = max(self._remaining, 0) + 1
        chunk = self._stream.read(size)
        self._remaining -= len(chunk)
        if self._remaining < 0:
            raise ValueError(
                "decompressed XML exceeded the configured byte safety limit"
            )
        return chunk

    def close(self) -> None:
        self._stream.close()

    def __enter__(self) -> _CappedStream:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


def open_xml(path: Path, max_decompressed_bytes: int | None) -> BinaryIO:
    """Open ``path`` for streaming, optionally capping decompressed bytes."""
    stream: BinaryIO = (
        gzip.open(path, "rb") if path.suffix.lower() == ".gz" else path.open("rb")
    )
    if max_decompressed_bytes is None:
        return stream
    return _CappedStream(stream, max_decompressed_bytes)


def _text(node: ET.Element | None) -> str:
    if node is None:
        return ""
    return " ".join("".join(node.itertext()).split())


def _record(article: ET.Element) -> dict[str, object] | None:
    medline = article.find("MedlineCitation")
    citation = medline.find("Article") if medline is not None else None
    pmid_node = medline.find("PMID") if medline is not None else None
    pmid = _text(pmid_node)
    if not pmid or citation is None:
        return None

    title = _text(citation.find("ArticleTitle"))
    abstract = " ".join(
        filter(None, (_text(x) for x in citation.findall("Abstract/AbstractText")))
    )
    ids: dict[str, str] = {}
    for item in article.findall(".//PubmedData/ArticleIdList/ArticleId"):
        kind = item.attrib.get("IdType", "").lower()
        value = _text(item)
        if kind and value:
            ids[kind] = value
    mesh = [
        _text(x.find("DescriptorName"))
        for x in article.findall(".//MeshHeading")
        if x.find("DescriptorName") is not None
    ]
    return {
        "pmid": pmid,
        "title": title,
        "abstract": abstract,
        "doi": ids.get("doi", ""),
        "pmcid": ids.get("pmc", ""),
        "mesh": mesh,
    }


def iter_pubmed_stream(
    path: str | Path,
    *,
    max_decompressed_bytes: int | None = DEFAULT_MAX_DECOMPRESSED_BYTES,
    stats: dict[str, int] | None = None,
) -> Iterator[tuple[str, object]]:
    """Yield ``("article", record)`` and ``("delete", pmid)`` events.

    Memory stays bounded to one PubMed element, and ``DeleteCitation`` blocks
    are surfaced explicitly so callers can remove withdrawn citations instead
    of silently keeping them searchable.

    When ``stats`` is given, articles that fail record validation (missing
    PMID or citation) are counted under ``stats["rejected_invalid"]`` instead
    of being dropped silently.
    """
    source = Path(path)
    stack: list[ET.Element] = []
    with open_xml(source, max_decompressed_bytes) as stream:
        for event, element in ET.iterparse(stream, events=("start", "end")):
            if event == "start":
                stack.append(element)
                continue
            if element.tag == "PubmedArticle":
                record = _record(element)
                if len(stack) > 1:
                    stack[-2].remove(element)
                element.clear()
                stack.pop()
                if record is not None:
                    yield "article", record
                elif stats is not None:
                    stats["rejected_invalid"] += 1
                continue
            if element.tag == "DeleteCitation":
                pmids = [
                    pmid
                    for pmid in (_text(child) for child in element.findall("PMID"))
                    if pmid
                ]
                if len(stack) > 1:
                    stack[-2].remove(element)
                element.clear()
                stack.pop()
                for pmid in pmids:
                    yield "delete", pmid
                continue
            stack.pop()


def iter_pubmed_records(path: str | Path) -> Iterator[dict[str, object]]:
    """Yield normalized article records with memory bounded to one article."""
    for kind, payload in iter_pubmed_stream(path):
        if kind == "article":
            yield payload  # type: ignore[misc]


def initialize_database(connection: sqlite3.Connection) -> None:
    """Create the durable document, full-text and deletion-ledger schema."""
    connection.executescript(
        """
        PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS docs (
            pmid TEXT PRIMARY KEY,
            title TEXT NOT NULL,
            abstract TEXT NOT NULL,
            doi TEXT NOT NULL DEFAULT '',
            pmcid TEXT NOT NULL DEFAULT '',
            mesh_json TEXT NOT NULL DEFAULT '[]',
            content_sha256 TEXT NOT NULL
        );
        CREATE VIRTUAL TABLE IF NOT EXISTS docs_fts USING fts5(
            pmid UNINDEXED, title, abstract, mesh
        );
        CREATE TABLE IF NOT EXISTS deletion_ledger (
            pmid TEXT PRIMARY KEY,
            source_file TEXT NOT NULL,
            deleted_at_utc TEXT NOT NULL
        );
        """
    )


def ingest_file(
    path: str | Path,
    database: str | Path,
    *,
    max_decompressed_bytes: int | None = DEFAULT_MAX_DECOMPRESSED_BYTES,
    allow_reinstate: bool = False,
) -> dict[str, int]:
    """Import one PubMed baseline/update XML file transactionally.

    A previously deleted PMID remains tombstoned by default. Set
    ``allow_reinstate=True`` only after verifying that this input is a newer
    authoritative release than the deletion source; otherwise an old baseline
    re-import could resurrect a withdrawn citation.

    ``DeleteCitation`` entries remove their PMIDs from ``docs``, ``docs_fts``
    and the searchable index inside the same transaction and record a
    tombstone in ``deletion_ledger``. Empty inputs are rejected, and so is a
    file that parses records but contains no usable title, abstract or
    deletion, so a corrupted feed cannot be mistaken for a successful import.
    """
    source = Path(path)
    if not source.is_file():
        raise FileNotFoundError(source)
    db = Path(database)
    db.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(db)
    imported = skipped = parsed = deleted = skipped_deleted = 0
    invalid_stats = {"rejected_invalid": 0}
    pending_deletions: set[str] = set()
    try:
        initialize_database(connection)
        with connection:
            for kind, payload in iter_pubmed_stream(
                source,
                max_decompressed_bytes=max_decompressed_bytes,
                stats=invalid_stats,
            ):
                if kind == "delete":
                    pending_deletions.add(str(payload))
                    continue
                record = payload  # type: ignore[assignment]
                parsed += 1
                pmid = str(record["pmid"])
                if not allow_reinstate and connection.execute(
                    "SELECT 1 FROM deletion_ledger WHERE pmid=?", (pmid,)
                ).fetchone():
                    skipped_deleted += 1
                    continue
                title = str(record["title"])
                abstract = str(record["abstract"])
                if not title and not abstract:
                    skipped += 1
                    continue
                mesh = list(record["mesh"])
                payload = json.dumps(
                    [record["pmid"], title, abstract, record["doi"], record["pmcid"], mesh],
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode()
                digest = hashlib.sha256(payload).hexdigest()
                connection.execute(
                    """INSERT INTO docs VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(pmid) DO UPDATE SET
                    title=excluded.title, abstract=excluded.abstract, doi=excluded.doi,
                    pmcid=excluded.pmcid, mesh_json=excluded.mesh_json,
                    content_sha256=excluded.content_sha256""",
                    (record["pmid"], title, abstract, record["doi"], record["pmcid"],
                     json.dumps(mesh, ensure_ascii=False), digest),
                )
                connection.execute("DELETE FROM docs_fts WHERE pmid=?", (record["pmid"],))
                connection.execute(
                    "INSERT INTO docs_fts(pmid,title,abstract,mesh) VALUES(?,?,?,?)",
                    (record["pmid"], title, abstract, " ".join(mesh)),
                )
                connection.execute(
                    "DELETE FROM deletion_ledger WHERE pmid=?", (record["pmid"],)
                )
                imported += 1
            # Deletions in one update file must win regardless of XML element order.
            # Apply them after all article events, and count each PMID once.
            for pmid in sorted(pending_deletions):
                connection.execute("DELETE FROM docs WHERE pmid=?", (pmid,))
                connection.execute("DELETE FROM docs_fts WHERE pmid=?", (pmid,))
                connection.execute(
                    """INSERT INTO deletion_ledger VALUES (?, ?, ?)
                    ON CONFLICT(pmid) DO UPDATE SET
                    source_file=excluded.source_file,
                    deleted_at_utc=excluded.deleted_at_utc""",
                    (pmid, source.name, datetime.now(UTC).isoformat()),
                )
                deleted += 1
            if parsed == 0 and deleted == 0:
                if invalid_stats["rejected_invalid"]:
                    # G-061: records were present but every one failed record
                    # validation — say so instead of the misleading "no records".
                    raise ValueError(
                        f"all {invalid_stats['rejected_invalid']} PubMed records in "
                        f"{source} were rejected as invalid (missing PMID or "
                        "citation); nothing accepted"
                    )
                raise ValueError(f"No PubMedArticle records found in {source}")
            active_records = parsed - skipped_deleted
            if (
                imported == 0
                and deleted == 0
                and active_records > 0
                and skipped == active_records
            ):
                raise ValueError(
                    f"all {parsed} parsed records in {source} lacked title and abstract"
                )
    finally:
        connection.close()
    return {
        "parsed": parsed,
        "imported": imported,
        "skipped_empty": skipped,
        "skipped_deleted": skipped_deleted,
        "deleted": deleted,
        "rejected_invalid": invalid_stats["rejected_invalid"],
    }

"""Streaming PubMed XML ingestion using the Python standard library."""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import sqlite3
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, BinaryIO, cast

from spark import notices
from spark.ingest_journal import utcnow_iso
from spark.provenance import is_schema_v3, record_source_event
from spark.source_manifest import parse_pubmed_filename
from spark.xml_guard import guard as guard_xml_prolog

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


class _HashingReader:
    """Hash raw source bytes as they are consumed by the XML reader."""

    def __init__(self, stream: BinaryIO) -> None:
        self._stream = stream
        self._digest = hashlib.sha256()
        self.bytes_read = 0

    def read(self, size: int = -1) -> bytes:
        chunk = self._stream.read(size)
        self._digest.update(chunk)
        self.bytes_read += len(chunk)
        return chunk

    def hexdigest(self) -> str:
        return self._digest.hexdigest()

    def close(self) -> None:
        self._stream.close()


def _stat_identity(info: os.stat_result) -> tuple[int, int, int, int, int]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def open_xml(path: Path, max_decompressed_bytes: int | None) -> BinaryIO:
    """Open ``path`` for streaming, optionally capping decompressed bytes.

    The stream is wrapped in the entity-expansion prolog guard, so every
    consumer of ``open_xml`` (PubMed ingest, MeSH ingest, the coordinator's
    default path) fails closed on hostile or truncated prologs before any
    parser sees them.
    """
    stream = cast(
        BinaryIO, gzip.open(path, "rb") if path.suffix.lower() == ".gz" else path.open("rb")
    )
    if max_decompressed_bytes is not None:
        stream = cast(BinaryIO, _CappedStream(stream, max_decompressed_bytes))
    return cast(BinaryIO, guard_xml_prolog(stream))


_DOI_RE = re.compile(r"^10\.\d+/\S+$")
_PMCID_DIGITS_RE = re.compile(r"^(?:PMC)?(\d+)$", re.IGNORECASE)
_ARABIC_RE = re.compile(r"[\u0600-\u06FF]")
_ARABIC_DIACRITICS_RE = re.compile(
    r"[\u0610-\u061A\u0640\u064B-\u065F\u0670\u06D6-\u06ED]"
)
_ARABIC_FOLD_TABLE = str.maketrans(
    {
        "أ": "ا",
        "إ": "ا",
        "آ": "ا",
        "ٱ": "ا",
        "ى": "ي",
        "ة": "ه",
        "ؤ": "و",
        "ئ": "ي",
    }
)


def contains_arabic(text: str) -> bool:
    """Return True when ``text`` contains any Arabic-script character."""
    return _ARABIC_RE.search(text) is not None


def normalize_arabic(text: str) -> str:
    """Normalize Arabic variants for indexing/search without altering stored text."""
    return _ARABIC_DIACRITICS_RE.sub("", text).translate(_ARABIC_FOLD_TABLE)


def _format_abstract_sections(nodes: list[ET.Element]) -> str:
    parts: list[str] = []
    for node in nodes:
        body = _text(node)
        if not body:
            continue
        label = (node.attrib.get("Label") or "").strip()
        parts.append(f"{label}: {body}" if label else body)
    return " ".join(parts)


def _normalize_doi(value: str) -> str:
    candidate = value.strip()
    return candidate if _DOI_RE.fullmatch(candidate) else ""


def _normalize_pmcid(value: str) -> str:
    candidate = value.strip()
    match = _PMCID_DIGITS_RE.fullmatch(candidate)
    if match is None:
        return ""
    return f"PMC{match.group(1)}"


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
    abstract = _format_abstract_sections(citation.findall("Abstract/AbstractText"))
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
        "doi": _normalize_doi(ids.get("doi", "")),
        "pmcid": _normalize_pmcid(ids.get("pmc", "")),
        "mesh": mesh,
    }


def _book_rejection_of(book: ET.Element) -> dict[str, str] | None:
    doc = book.find("BookDocument")
    if doc is None:
        return {"pmid": "", "reason": "missing BookDocument"}
    pmid = _text(doc.find("PMID"))
    if not pmid or not pmid.isdigit() or int(pmid) <= 0:
        return {"pmid": pmid, "reason": INVALID_PMID_REASON}
    return None


def _book_record(book: ET.Element) -> dict[str, object] | None:
    doc = book.find("BookDocument")
    if doc is None:
        return None
    pmid = _text(doc.find("PMID"))
    if not pmid:
        return None
    title = _text(doc.find("ArticleTitle")) or _text(doc.find("Book/BookTitle"))
    abstract = _format_abstract_sections(doc.findall("Abstract/AbstractText"))
    ids: dict[str, str] = {}
    for item in book.findall(".//PubmedBookData/ArticleIdList/ArticleId"):
        kind = item.attrib.get("IdType", "").lower()
        value = _text(item)
        if kind and value:
            ids[kind] = value
    return {
        "pmid": pmid,
        "title": title,
        "abstract": abstract,
        "doi": _normalize_doi(ids.get("doi", "")),
        "pmcid": _normalize_pmcid(ids.get("pmc", "")),
        "mesh": [],
    }


_PUB_YEAR_RE = re.compile(r"\b(1[89]\d{2}|20\d{2}|2100)\b")


def _parse_pub_year(year_text: str, medline_date: str = "") -> int | None:
    candidate = year_text.strip()
    if candidate.isdigit() and 1800 <= int(candidate) <= 2100:
        return int(candidate)
    match = _PUB_YEAR_RE.search(medline_date)
    return int(match.group(1)) if match else None


def _extract_article_meta(article: ET.Element) -> dict[str, Any]:
    medline = article.find("MedlineCitation")
    citation = medline.find("Article") if medline is not None else None
    if citation is None:
        return {
            "journal": "",
            "pub_year": None,
            "language": "",
            "pub_types": [],
            "authors": [],
        }
    journal = _text(citation.find("Journal/Title")) or _text(
        citation.find("Journal/ISOAbbreviation")
    )
    pub_year = _parse_pub_year(
        _text(citation.find("Journal/JournalIssue/PubDate/Year")),
        _text(citation.find("Journal/JournalIssue/PubDate/MedlineDate")),
    )
    language = _text(citation.find("Language")).lower()
    pub_types = sorted(
        {
            _text(node)
            for node in citation.findall("PublicationTypeList/PublicationType")
            if _text(node)
        }
    )
    authors: list[str] = []
    for author in citation.findall("AuthorList/Author"):
        collective = _text(author.find("CollectiveName"))
        if collective:
            authors.append(collective)
            continue
        last = _text(author.find("LastName"))
        fore = _text(author.find("ForeName")) or _text(author.find("Initials"))
        full = " ".join(part for part in (fore, last) if part)
        if full:
            authors.append(full)
    return {
        "journal": journal,
        "pub_year": pub_year,
        "language": language,
        "pub_types": pub_types,
        "authors": authors,
    }


def _extract_book_meta(book: ET.Element) -> dict[str, Any]:
    doc = book.find("BookDocument")
    if doc is None:
        return {
            "journal": "",
            "pub_year": None,
            "language": "",
            "pub_types": [],
            "authors": [],
        }
    journal = _text(doc.find("Book/BookTitle"))
    pub_year = _parse_pub_year(
        _text(doc.find("Book/PubDate/Year")),
        _text(doc.find("Book/PubDate/MedlineDate")),
    )
    language = _text(doc.find("Language")).lower()
    pub_types = sorted(
        {
            _text(node)
            for node in doc.findall("PublicationType")
            if _text(node)
        }
    )
    authors: list[str] = []
    for author in doc.findall(".//AuthorList/Author"):
        collective = _text(author.find("CollectiveName"))
        if collective:
            authors.append(collective)
            continue
        last = _text(author.find("LastName"))
        fore = _text(author.find("ForeName")) or _text(author.find("Initials"))
        full = " ".join(part for part in (fore, last) if part)
        if full:
            authors.append(full)
    return {
        "journal": journal,
        "pub_year": pub_year,
        "language": language,
        "pub_types": pub_types,
        "authors": authors,
    }


def _upsert_docs_meta(
    connection: sqlite3.Connection,
    pmid: str,
    meta: dict[str, Any] | None,
) -> None:
    """Persist bibliographic metadata and editorial notices atomically."""
    if meta is None or "notices" not in meta:
        notices.forget(connection, pmid)
    else:
        notices.store(connection, pmid, meta["notices"])
    if meta is None:
        return
    connection.execute(
        """INSERT INTO docs_meta(pmid, journal, pub_year, language, pub_types_json, authors_json)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(pmid) DO UPDATE SET
        journal=excluded.journal,
        pub_year=excluded.pub_year,
        language=excluded.language,
        pub_types_json=excluded.pub_types_json,
        authors_json=excluded.authors_json""",
        (
            pmid,
            str(meta.get("journal") or ""),
            meta.get("pub_year"),
            str(meta.get("language") or "").lower(),
            json.dumps(list(meta.get("pub_types") or []), ensure_ascii=False),
            json.dumps(list(meta.get("authors") or []), ensure_ascii=False),
        ),
    )


def _fts_delete(
    connection: sqlite3.Connection, rowid: int, *, v3: bool
) -> None:
    """Delete an existing FTS5 row from either standalone (v2) or external-content (v3)."""
    if v3:
        old = connection.execute(
            "SELECT rowid, pmid, title, abstract, mesh FROM docs_fts_content WHERE rowid=?",
            (rowid,),
        ).fetchone()
        if old is not None:
            connection.execute(
                "INSERT INTO docs_fts(docs_fts, rowid, pmid, title, abstract, mesh) "
                "VALUES('delete', ?, ?, ?, ?, ?)",
                old,
            )
    else:
        connection.execute("DELETE FROM docs_fts WHERE rowid=?", (rowid,))


def _fts_insert(
    connection: sqlite3.Connection,
    rowid: int,
    pmid: str,
    title: str,
    abstract: str,
    mesh_json: str,
    mesh_text: str,
    *,
    v3: bool,
) -> None:
    """Insert an FTS5 row using ``mesh_json`` in v3 (matches view) or ``mesh_text`` in v2."""
    connection.execute(
        "INSERT INTO docs_fts(rowid,pmid,title,abstract,mesh) VALUES(?,?,?,?,?)",
        (rowid, pmid, title, abstract, mesh_json if v3 else mesh_text),
    )


def _sync_arabic_fts(
    connection: sqlite3.Connection,
    rowid: int,
    pmid: str,
    title: str,
    abstract: str,
    mesh_text: str,
) -> None:
    """Keep the sparse normalized Arabic shadow index in sync with docs."""
    connection.execute("DELETE FROM docs_fts_ar WHERE rowid=?", (rowid,))
    if contains_arabic(title) or contains_arabic(abstract) or contains_arabic(mesh_text):
        connection.execute(
            "INSERT INTO docs_fts_ar(rowid,pmid,title,abstract,mesh) VALUES(?,?,?,?,?)",
            (
                rowid,
                pmid,
                normalize_arabic(title),
                normalize_arabic(abstract),
                normalize_arabic(mesh_text),
            ),
        )


def iter_pubmed_stream(
    path: str | Path,
    *,
    max_decompressed_bytes: int | None = DEFAULT_MAX_DECOMPRESSED_BYTES,
    stream: BinaryIO | None = None,
) -> Iterator[tuple[str, Any]]:
    """Yield ``("article", record)`` and ``("delete", pmid)`` events.

    Memory stays bounded to one PubMed element, and ``DeleteCitation`` blocks
    are surfaced explicitly so callers can remove withdrawn citations instead
    of silently keeping them searchable. Rejected articles carry ``position``,
    the 1-based position of the ``PubmedArticle`` element in the file, and
    indexed records carry ``_source_position`` with the same meaning — both
    match the update coordinator's stream, keeping ``rejected_records``
    semantics identical across ingestion paths.
    """
    source = Path(path)
    stack: list[ET.Element] = []
    article_position = 0
    def _walk(xml_stream: BinaryIO) -> Iterator[tuple[str, Any]]:
        nonlocal article_position
        for event, element in ET.iterparse(xml_stream, events=("start", "end")):
            if event == "start":
                stack.append(element)
                continue
            if element.tag in ("PubmedArticle", "PubmedBookArticle"):
                article_position += 1
                meta: dict[str, Any] | None = None
                if element.tag == "PubmedArticle":
                    rejection = rejection_of(element)
                    if not rejection:
                        record = _record(element)
                        meta = _extract_article_meta(element) if record is not None else None
                        if meta is not None:
                            meta["notices"] = notices.extract_notices(element)
                    else:
                        record = None
                else:
                    rejection = _book_rejection_of(element)
                    if not rejection:
                        record = _book_record(element)
                        meta = _extract_book_meta(element) if record is not None else None
                    else:
                        record = None
                if len(stack) > 1:
                    stack[-2].remove(element)
                element.clear()
                stack.pop()
                if record is not None:
                    record["_source_position"] = article_position
                    record["_meta"] = meta
                    yield "article", record
                else:
                    assert rejection is not None  # record is None only when rejected
                    yield "reject", {**rejection, "position": article_position}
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

    if stream is not None:
        # Caller-supplied streams must clear the same prolog guard as
        # open_xml: no ingestion path may reach a parser unguarded.
        yield from _walk(guard_xml_prolog(stream))
    else:
        with open_xml(source, max_decompressed_bytes) as opened:
            yield from _walk(opened)


def iter_pubmed_records(path: str | Path) -> Iterator[dict[str, object]]:
    """Yield normalized article records with memory bounded to one article."""
    for kind, payload in iter_pubmed_stream(path):
        if kind == "article":
            record = dict(payload)
            record.pop("_source_position", None)  # internal stream metadata
            record.pop("_meta", None)
            yield record


def fts_rowid(pmid: object) -> int:
    """Return the FTS5 rowid for ``pmid``, failing closed on non-canonical ids.

    ``docs_fts.pmid`` is UNINDEXED, so filtering on it scans the whole table.
    Keying each row by the integer PMID makes replace/delete an index lookup.
    """
    text = str(pmid)
    if not (text.isascii() and text.isdigit() and text[0] != "0"):
        raise ValueError(f"PMID must be a positive integer, got {text!r}")
    return int(text)


def _migrate_fts_rowids(connection: sqlite3.Connection) -> None:
    """Rebuild indexes written before FTS rows were keyed by PMID (runs once)."""
    marker = "SELECT 1 FROM spark_meta WHERE key='fts_rowid_is_pmid'"
    if connection.execute(marker).fetchone():
        return
    with connection:
        rows = connection.execute("SELECT pmid,title,abstract,mesh_json FROM docs")
        connection.execute("DELETE FROM docs_fts")
        for pmid, title, abstract, mesh_json in rows:
            connection.execute(
                "INSERT INTO docs_fts(rowid,pmid,title,abstract,mesh) VALUES(?,?,?,?,?)",
                (fts_rowid(pmid), pmid, title, abstract, " ".join(json.loads(mesh_json))),
            )
        connection.execute("INSERT INTO spark_meta VALUES('fts_rowid_is_pmid','1')")


def rejection_of(article: ET.Element) -> dict[str, str] | None:
    """Explain why ``article`` cannot be indexed, or ``None`` if it can."""
    pmid = _text(article.find("MedlineCitation/PMID"))
    if article.find("MedlineCitation/Article") is None:
        return {"pmid": pmid, "reason": "missing MedlineCitation/Article"}
    try:
        fts_rowid(pmid)
    except ValueError:
        return {"pmid": pmid, "reason": INVALID_PMID_REASON}
    return None


INVALID_PMID_REASON = "missing or invalid PMID"


def record_rejection(
    connection: sqlite3.Connection, source_file: str, position: int, pmid: str, reason: str
) -> None:
    """Persist one rejected record inside the caller's transaction."""
    connection.execute(
        "INSERT OR REPLACE INTO rejected_records VALUES (?,?,?,?)",
        (source_file, position, pmid, reason),
    )


def initialize_database(connection: sqlite3.Connection) -> None:
    """Create the durable document, full-text and deletion-ledger schema."""
    for statement in notices.SCHEMA:
        connection.execute(statement)
    if is_schema_v3(connection):
        connection.executescript(
            """
            PRAGMA foreign_keys=ON;
            CREATE VIRTUAL TABLE IF NOT EXISTS docs_fts_ar USING fts5(
                pmid UNINDEXED, title, abstract, mesh
            );
            CREATE TABLE IF NOT EXISTS docs_meta (
                pmid TEXT PRIMARY KEY,
                journal TEXT NOT NULL DEFAULT '',
                pub_year INTEGER,
                language TEXT NOT NULL DEFAULT '',
                pub_types_json TEXT NOT NULL DEFAULT '[]',
                authors_json TEXT NOT NULL DEFAULT '[]'
            );
            CREATE INDEX IF NOT EXISTS docs_meta_year ON docs_meta(pub_year);
            CREATE INDEX IF NOT EXISTS docs_meta_language ON docs_meta(language);
            CREATE INDEX IF NOT EXISTS docs_meta_journal ON docs_meta(journal);
            """
        )
        return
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
        CREATE VIRTUAL TABLE IF NOT EXISTS docs_fts_ar USING fts5(
            pmid UNINDEXED, title, abstract, mesh
        );
        CREATE TABLE IF NOT EXISTS deletion_ledger (
            pmid TEXT PRIMARY KEY,
            source_file TEXT NOT NULL,
            deleted_at_utc TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS record_source_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            pmid TEXT NOT NULL,
            action TEXT NOT NULL CHECK(action IN ('upsert', 'delete')),
            content_sha256 TEXT NOT NULL DEFAULT '',
            source_file TEXT NOT NULL,
            source_kind TEXT NOT NULL,
            source_release TEXT NOT NULL,
            source_sequence INTEGER NOT NULL,
            source_sha256 TEXT NOT NULL,
            source_size_bytes INTEGER NOT NULL,
            recorded_at_utc TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS record_source_history_pmid
            ON record_source_history(pmid, id);
        CREATE INDEX IF NOT EXISTS record_source_history_source
            ON record_source_history(source_sha256);
        CREATE TABLE IF NOT EXISTS rejected_records (
            source_file TEXT NOT NULL,
            position INTEGER NOT NULL,
            pmid TEXT NOT NULL,
            reason TEXT NOT NULL,
            PRIMARY KEY (source_file, position)
        );
        CREATE TABLE IF NOT EXISTS docs_meta (
            pmid TEXT PRIMARY KEY,
            journal TEXT NOT NULL DEFAULT '',
            pub_year INTEGER,
            language TEXT NOT NULL DEFAULT '',
            pub_types_json TEXT NOT NULL DEFAULT '[]',
            authors_json TEXT NOT NULL DEFAULT '[]'
        );
        CREATE INDEX IF NOT EXISTS docs_meta_year ON docs_meta(pub_year);
        CREATE INDEX IF NOT EXISTS docs_meta_language ON docs_meta(language);
        CREATE INDEX IF NOT EXISTS docs_meta_journal ON docs_meta(journal);
        CREATE TABLE IF NOT EXISTS spark_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
        """
    )
    _migrate_fts_rowids(connection)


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

    Every applied upsert and delete is recorded in ``record_source_history``
    through the shared provenance writer, so evidence collected through this
    legacy path matches the coordinated update path. The NLM file name decides
    the recorded kind/release/sequence (unrecognized names still ingest, with
    ``kind='unknown'``); the sha256 and size always come from the bytes on disk.
    """
    source = Path(path)
    if not source.is_file():
        raise FileNotFoundError(source)
    db = Path(database)
    db.parent.mkdir(parents=True, exist_ok=True)
    try:
        source_kind, source_release, source_sequence = parse_pubmed_filename(source.name)
    except ValueError:
        source_kind, source_release, source_sequence = "unknown", "", 0
    source_sha256 = ""
    source_size_bytes = 0
    started_at = utcnow_iso()
    connection = sqlite3.connect(db)
    imported = skipped = parsed = deleted = skipped_deleted = 0
    invalid = 0
    pending_deletions: set[str] = set()
    try:
        initialize_database(connection)
        with connection:
            v3_schema = is_schema_v3(connection)
            history_table = (
                "record_source_events_v3" if v3_schema else "record_source_history"
            )
            history_floor = int(
                connection.execute(
                    f"SELECT COALESCE(MAX(id), 0) FROM {history_table}"
                ).fetchone()[0]
            )
            raw = source.open("rb")
            active_stream: BinaryIO | None = None
            try:
                before_fd = os.fstat(raw.fileno())
                before_path = source.stat()
                if _stat_identity(before_fd) != _stat_identity(before_path):
                    raise ValueError(f"source path changed while opening {source.name}")
                hashing = _HashingReader(raw)
                decoded: BinaryIO = cast(
                    BinaryIO,
                    gzip.GzipFile(fileobj=hashing, mode="rb")
                    if source.suffix.lower() == ".gz"
                    else hashing,
                )
                active_stream = (
                    decoded
                    if max_decompressed_bytes is None
                    else cast(BinaryIO, _CappedStream(decoded, max_decompressed_bytes))
                )
                for kind, payload in iter_pubmed_stream(
                    source,
                    max_decompressed_bytes=max_decompressed_bytes,
                    stream=active_stream,
                ):
                    if kind == "delete":
                        pending_deletions.add(str(payload))
                        continue
                    if kind == "reject":
                        record_rejection(
                            connection, source.name, int(payload["position"]),
                            str(payload["pmid"]), str(payload["reason"]),
                        )
                        if str(payload["reason"]) == INVALID_PMID_REASON:
                            invalid += 1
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
                        record_rejection(
                            connection, source.name,
                            int(cast(int, record["_source_position"])),
                            pmid, "empty title and abstract",
                        )
                        continue
                    mesh = list(record["mesh"])
                    payload = json.dumps(
                        [record["pmid"], title, abstract, record["doi"], record["pmcid"], mesh],
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ).encode()
                    digest = hashlib.sha256(payload).hexdigest()
                    rowid = fts_rowid(record["pmid"])
                    mesh_json = json.dumps(mesh, ensure_ascii=False)
                    mesh_text = " ".join(mesh)
                    _fts_delete(connection, rowid, v3=v3_schema)
                    connection.execute(
                        """INSERT INTO docs VALUES (?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(pmid) DO UPDATE SET
                        title=excluded.title, abstract=excluded.abstract, doi=excluded.doi,
                        pmcid=excluded.pmcid, mesh_json=excluded.mesh_json,
                        content_sha256=excluded.content_sha256""",
                        (record["pmid"], title, abstract, record["doi"], record["pmcid"],
                         mesh_json, digest),
                    )
                    _fts_insert(
                        connection, rowid, str(record["pmid"]), title, abstract,
                        mesh_json, mesh_text, v3=v3_schema,
                    )
                    _sync_arabic_fts(
                        connection, rowid, str(record["pmid"]), title, abstract, mesh_text
                    )
                    _upsert_docs_meta(connection, str(record["pmid"]), record.get("_meta"))
                    connection.execute(
                        "DELETE FROM deletion_ledger WHERE pmid=?", (record["pmid"],)
                    )
                    record_source_event(
                        connection,
                        pmid=str(record["pmid"]),
                        action="upsert",
                        content_sha256=digest,
                        source_file=source.name,
                        source_kind=source_kind,
                        source_release=source_release,
                        source_sequence=source_sequence,
                        source_sha256=source_sha256,
                        source_size_bytes=source_size_bytes,
                        recorded_at_utc=started_at,
                    )
                    imported += 1
                # Drain to EOF so the gzip trailer/CRC and every trailing raw byte
                # are hashed before committing the transaction.
                while active_stream.read(1024 * 1024):
                    pass
                after_fd = os.fstat(raw.fileno())
                after_path = source.stat()
                if (
                    _stat_identity(before_fd) != _stat_identity(after_fd)
                    or _stat_identity(after_fd) != _stat_identity(after_path)
                ):
                    raise ValueError(f"source identity changed during parsing: {source.name}")
                source_sha256 = hashing.hexdigest()
                source_size_bytes = hashing.bytes_read
            finally:
                try:
                    if active_stream is not None:
                        active_stream.close()
                finally:
                    raw.close()
            # Deletions in one update file must win regardless of XML element order.
            # Apply them after all article events, and count each PMID once.
            delete_position = 0
            for pmid in sorted(pending_deletions):
                try:
                    rowid = fts_rowid(pmid)
                except ValueError:
                    delete_position += 1
                    invalid += 1
                    record_rejection(
                        connection, source.name, -delete_position,
                        pmid, INVALID_PMID_REASON,
                    )
                    continue
                prior = connection.execute(
                    "SELECT content_sha256 FROM docs WHERE pmid=?", (pmid,)
                ).fetchone()
                _fts_delete(connection, rowid, v3=v3_schema)
                connection.execute("DELETE FROM docs WHERE pmid=?", (pmid,))
                connection.execute("DELETE FROM docs_fts_ar WHERE rowid=?", (rowid,))
                connection.execute("DELETE FROM docs_meta WHERE pmid=?", (pmid,))
                notices.forget(connection, pmid)
                connection.execute(
                    """INSERT INTO deletion_ledger VALUES (?, ?, ?)
                    ON CONFLICT(pmid) DO UPDATE SET
                    source_file=excluded.source_file,
                    deleted_at_utc=excluded.deleted_at_utc""",
                    (pmid, source.name, datetime.now(UTC).isoformat()),
                )
                record_source_event(
                    connection,
                    pmid=pmid,
                    action="delete",
                    content_sha256=str(prior[0]) if prior else "",
                    source_file=source.name,
                    source_kind=source_kind,
                    source_release=source_release,
                    source_sequence=source_sequence,
                    source_sha256=source_sha256,
                    source_size_bytes=source_size_bytes,
                    recorded_at_utc=started_at,
                )
                deleted += 1
            if parsed == 0 and deleted == 0:
                if invalid:
                    raise ValueError(
                        f"all {invalid} parsed records in {source} were rejected as "
                        f"invalid (rejected_invalid={invalid})"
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
            if v3_schema:
                old_blob_ids = [
                    int(r[0])
                    for r in connection.execute(
                        "SELECT DISTINCT source_id FROM record_source_events_v3 WHERE id > ?",
                        (history_floor,),
                    ).fetchall()
                ]
                for old_id in old_blob_ids:
                    meta_row = connection.execute(
                        "SELECT source_file, source_kind, source_release, source_sequence "
                        "FROM source_blobs WHERE id=?",
                        (old_id,),
                    ).fetchone()
                    if meta_row is None:
                        continue
                    s_file, s_kind, s_rel, s_seq = meta_row
                    connection.execute(
                        """INSERT OR IGNORE INTO source_blobs(
                               source_sha256, source_file, source_kind,
                               source_release, source_sequence, source_size_bytes)
                           VALUES (?, ?, ?, ?, ?, ?)""",
                        (source_sha256, s_file, s_kind, s_rel, s_seq, source_size_bytes),
                    )
                    new_blob = connection.execute(
                        """SELECT id FROM source_blobs
                           WHERE source_sha256=? AND source_file=? AND source_kind=?
                             AND source_release=? AND source_sequence=? AND source_size_bytes=?""",
                        (source_sha256, s_file, s_kind, s_rel, s_seq, source_size_bytes),
                    ).fetchone()
                    assert new_blob is not None
                    new_id = int(new_blob[0])
                    if new_id != old_id:
                        connection.execute(
                            "UPDATE record_source_events_v3 SET source_id=? "
                            "WHERE id > ? AND source_id=?",
                            (new_id, history_floor, old_id),
                        )
                        still_used = connection.execute(
                            "SELECT 1 FROM record_source_events_v3 WHERE source_id=? LIMIT 1",
                            (old_id,),
                        ).fetchone()
                        if still_used is None:
                            connection.execute(
                                "DELETE FROM source_blobs WHERE id=?", (old_id,)
                            )
            else:
                connection.execute(
                    "UPDATE record_source_history "
                    "SET source_sha256=?, source_size_bytes=? WHERE id > ?",
                    (source_sha256, source_size_bytes, history_floor),
                )
    finally:
        connection.close()
    return {
        "parsed": parsed,
        "imported": imported,
        "skipped_empty": skipped,
        "skipped_deleted": skipped_deleted,
        "rejected_invalid": invalid,
        "deleted": deleted,
    }

"""Source and evidence integrity helpers."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path

from spark.notices import editorial_status

MAX_QUOTE_LENGTH = 10_000
EVIDENCE_FIELDS = ("abstract", "title", "any")

# Column contract of record_source_history. Both ingestion paths write through
# record_source_event, and source_history refuses to read a table that deviates
# from this shape instead of failing with a raw driver error mid-query.
EXPECTED_HISTORY_COLUMNS = frozenset({
    "id", "pmid", "action", "content_sha256", "source_file", "source_kind",
    "source_release", "source_sequence", "source_sha256", "source_size_bytes",
    "recorded_at_utc",
})


def is_schema_v3(connection: sqlite3.Connection) -> bool:
    """Return True when ``connection`` targets a migrated Schema v3 database."""
    row = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='spark_meta'"
    ).fetchone()
    if row is None:
        return False
    flag = connection.execute(
        "SELECT value FROM spark_meta WHERE key='schema_version'"
    ).fetchone()
    return flag is not None and str(flag[0]) == "3"


def record_source_event(
    connection: sqlite3.Connection,
    *,
    pmid: str,
    action: str,
    content_sha256: str,
    source_file: str,
    source_kind: str,
    source_release: str,
    source_sequence: int,
    source_sha256: str,
    source_size_bytes: int,
    recorded_at_utc: str,
) -> None:
    """Append one source-history row inside the caller's transaction.

    Both ingestion paths (``spark.ingest.ingest_file`` and the update
    coordinator) write through this single helper, so the provenance table
    keeps one schema and one row shape regardless of the path used.
    """
    if action not in ("upsert", "delete"):
        raise ValueError(f"action must be 'upsert' or 'delete', got {action!r}")
    if is_schema_v3(connection):
        connection.execute(
            """INSERT OR IGNORE INTO source_blobs(
                   source_sha256, source_file, source_kind,
                   source_release, source_sequence, source_size_bytes)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (
                str(source_sha256), str(source_file), str(source_kind),
                str(source_release), int(source_sequence), int(source_size_bytes),
            ),
        )
        blob = connection.execute(
            """SELECT id FROM source_blobs
               WHERE source_sha256=? AND source_file=? AND source_kind=?
                 AND source_release=? AND source_sequence=? AND source_size_bytes=?""",
            (
                str(source_sha256), str(source_file), str(source_kind),
                str(source_release), int(source_sequence), int(source_size_bytes),
            ),
        ).fetchone()
        assert blob is not None
        connection.execute(
            """INSERT INTO record_source_events_v3(
                   pmid, action, content_sha256, source_id, recorded_at_utc)
               VALUES (?, ?, ?, ?, ?)""",
            (str(pmid), action, str(content_sha256), int(blob[0]), str(recorded_at_utc)),
        )
        return
    connection.execute(
        """INSERT INTO record_source_history(
               pmid, action, content_sha256, source_file, source_kind,
               source_release, source_sequence, source_sha256,
               source_size_bytes, recorded_at_utc)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            str(pmid), action, str(content_sha256), str(source_file), str(source_kind),
            str(source_release), int(source_sequence), str(source_sha256),
            int(source_size_bytes), str(recorded_at_utc),
        ),
    )


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def md5_file(path: str | Path) -> str:
    """Stream an MD5 digest, mirroring ``sha256_file`` for official sidecars."""
    digest = hashlib.md5()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_only_uri(database: str | Path) -> str:
    """SQLite read-only URI, percent-encoding ``?``, ``#`` and ``%`` in the path."""
    return Path(database).resolve().as_uri() + "?mode=ro"


def verify_evidence(
    database: str | Path,
    pmid: str,
    quote: str,
    *,
    field: str = "abstract",
) -> dict[str, object]:
    """Verify exact record text and independently recompute the stored record hash.

    ``field`` selects the searchable text: ``"abstract"`` (default, backward
    compatible), ``"title"``, or ``"any"`` (abstract first, then title).
    Offsets are Python Unicode code-point offsets into the matched text. The
    response also reports whether the PMID sits in the deletion ledger, when
    one exists. A text match is not evidence that the quote scientifically
    supports a claim.
    """
    if field not in EVIDENCE_FIELDS:
        raise ValueError(f"field must be one of: {', '.join(EVIDENCE_FIELDS)}")
    if not quote.strip():
        raise ValueError("quote must not be empty")
    if len(quote) > MAX_QUOTE_LENGTH:
        raise ValueError(f"quote must not exceed {MAX_QUOTE_LENGTH} characters")
    if not Path(database).is_file():
        raise ValueError(f"index database is missing or uninitialized: {database}")
    # Read-only: a wrong path must never materialize an empty database file.
    connection = sqlite3.connect(read_only_uri(database), uri=True)
    try:
        try:
            schema_tables = connection.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' "
                "AND name IN ('docs', 'docs_fts')"
            ).fetchone()[0]
        except sqlite3.Error as exc:
            raise ValueError(
                f"index database is not a readable SPARK index: {database}"
            ) from exc
        if schema_tables < 2:
            raise ValueError(
                f"index database is missing required tables (not a SPARK index): {database}"
            )
        editorial = editorial_status(connection, pmid)
        row = connection.execute(
            """SELECT pmid,title,abstract,doi,pmcid,mesh_json,content_sha256
            FROM docs WHERE pmid=?""",
            (pmid,),
        ).fetchone()
        if row is None:
            ledger_exists = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='deletion_ledger'"
            ).fetchone()
            is_deleted = (
                connection.execute(
                    "SELECT 1 FROM deletion_ledger WHERE pmid=?", (pmid,)
                ).fetchone()
                is not None
                if ledger_exists is not None
                else False
            )
            return {
                "pmid": pmid,
                "document_found": False,
                "quote_found": False,
                "match_field": None,
                "record_integrity_valid": False,
                "is_deleted": is_deleted,
                "editorial": editorial,
            }
        stored_pmid, title, abstract, doi, pmcid, mesh_json, stored_digest = row
        candidates: list[tuple[str, str]] = []
        if field in ("abstract", "any"):
            candidates.append(("abstract", abstract))
        if field in ("title", "any"):
            candidates.append(("title", title))
        start = -1
        match_field: str | None = None
        for name, text in candidates:
            start = text.find(quote)
            if start >= 0:
                match_field = name
                break
        try:
            mesh = json.loads(mesh_json)
            payload = json.dumps(
                [stored_pmid, title, abstract, doi, pmcid, mesh],
                ensure_ascii=False,
                separators=(",", ":"),
            ).encode()
            computed_digest = hashlib.sha256(payload).hexdigest()
            integrity_valid = computed_digest == stored_digest
        except (TypeError, ValueError):
            computed_digest = None
            integrity_valid = False
        is_deleted = False
        if connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='deletion_ledger'"
        ).fetchone() is not None:
            is_deleted = (
                connection.execute(
                    "SELECT 1 FROM deletion_ledger WHERE pmid=?", (pmid,)
                ).fetchone()
                is not None
            )
        return {
            "pmid": pmid,
            "document_found": True,
            "record_integrity_valid": integrity_valid,
            "quote_found": start >= 0,
            "match_field": match_field,
            "start_offset": start if start >= 0 else None,
            "end_offset": start + len(quote) if start >= 0 else None,
            "stored_content_sha256": stored_digest,
            "computed_content_sha256": computed_digest,
            "is_deleted": is_deleted,
            "editorial": editorial,
        }
    finally:
        connection.close()


def source_history(database: str | Path, pmid: str) -> list[dict[str, object]]:
    """Return append-only source events for one PMID, oldest first.

    Older databases created before record-level source tracking are reported
    explicitly rather than being mistaken for a PMID with no history.
    """
    if not Path(database).is_file():
        raise ValueError(f"index database is missing or uninitialized: {database}")
    connection = sqlite3.connect(read_only_uri(database), uri=True)
    connection.row_factory = sqlite3.Row
    try:
        exists = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type IN ('table', 'view') "
            "AND name='record_source_history'"
        ).fetchone()
        if exists is None:
            raise RuntimeError(
                "record-level source history is unavailable in this database; "
                "rebuild or re-ingest with a version that records source provenance"
            )
        columns = {
            row[1] for row in connection.execute("PRAGMA table_info(record_source_history)")
        }
        missing = EXPECTED_HISTORY_COLUMNS - columns
        if missing:
            raise RuntimeError(
                "record_source_history is present but missing expected columns "
                f"({', '.join(sorted(missing))}); rebuild or re-ingest with a "
                "version that records source provenance"
            )
        rows = connection.execute(
            """SELECT pmid, action, content_sha256, source_file, source_kind,
                      source_release, source_sequence, source_sha256,
                      source_size_bytes, recorded_at_utc
               FROM record_source_history
               WHERE pmid=? ORDER BY id""",
            (str(pmid),),
        ).fetchall()
        return [dict(row) for row in rows]
    finally:
        connection.close()

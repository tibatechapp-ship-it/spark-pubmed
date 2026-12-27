"""Source and evidence integrity helpers."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path

MAX_QUOTE_LENGTH = 10_000
EVIDENCE_FIELDS = ("abstract", "title", "any")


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
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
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
        }
    finally:
        connection.close()

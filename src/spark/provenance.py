"""Source and evidence integrity helpers."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path

MAX_QUOTE_LENGTH = 10_000


def sha256_file(path: str | Path) -> str:
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_evidence(database: str | Path, pmid: str, quote: str) -> dict[str, object]:
    """Verify exact abstract text and independently recompute the stored record hash.

    Offsets are Python Unicode code-point offsets into the normalized abstract.
    A text match is not evidence that the quote scientifically supports a claim.
    """
    if not quote.strip():
        raise ValueError("quote must not be empty")
    if len(quote) > MAX_QUOTE_LENGTH:
        raise ValueError(f"quote must not exceed {MAX_QUOTE_LENGTH} characters")
    connection = sqlite3.connect(database)
    try:
        row = connection.execute(
            """SELECT pmid,title,abstract,doi,pmcid,mesh_json,content_sha256
            FROM docs WHERE pmid=?""",
            (pmid,),
        ).fetchone()
        if row is None:
            return {
                "pmid": pmid,
                "document_found": False,
                "quote_found": False,
                "record_integrity_valid": False,
            }
        stored_pmid, title, abstract, doi, pmcid, mesh_json, stored_digest = row
        start = abstract.find(quote)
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
        return {
            "pmid": pmid,
            "document_found": True,
            "record_integrity_valid": integrity_valid,
            "quote_found": start >= 0,
            "start_offset": start if start >= 0 else None,
            "end_offset": start + len(quote) if start >= 0 else None,
            "stored_content_sha256": stored_digest,
            "computed_content_sha256": computed_digest,
        }
    finally:
        connection.close()

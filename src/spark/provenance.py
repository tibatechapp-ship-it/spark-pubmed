"""Source and evidence integrity helpers."""
from __future__ import annotations

import hashlib
import sqlite3


def sha256_file(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_evidence(database: str, pmid: str, quote: str) -> dict[str, object]:
    """Verify that an exact evidence quote occurs in a stored abstract."""
    if not quote.strip():
        raise ValueError("quote must not be empty")
    connection = sqlite3.connect(database)
    try:
        row = connection.execute(
            "SELECT abstract,content_sha256 FROM docs WHERE pmid=?", (pmid,)
        ).fetchone()
        if row is None:
            return {"pmid": pmid, "document_found": False, "quote_found": False}
        abstract, digest = row
        start = abstract.find(quote)
        return {
            "pmid": pmid,
            "document_found": True,
            "quote_found": start >= 0,
            "start_offset": start if start >= 0 else None,
            "end_offset": start + len(quote) if start >= 0 else None,
            "stored_content_sha256": digest,
        }
    finally:
        connection.close()

"""MeSH XML ingestion and deterministic exact-term expansion."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import xml.etree.ElementTree as ET
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from spark.ingest import DEFAULT_MAX_DECOMPRESSED_BYTES, open_xml
from spark.provenance import read_only_uri


def _value(node: ET.Element | None) -> str:
    return " ".join("".join(node.itertext()).split()) if node is not None else ""


def iter_descriptors(
    path: str | Path,
    *,
    max_decompressed_bytes: int | None = DEFAULT_MAX_DECOMPRESSED_BYTES,
) -> Iterator[dict[str, Any]]:
    """Stream descriptor records from an NLM MeSH XML snapshot."""
    source = Path(path)
    stack: list[ET.Element] = []
    with open_xml(source, max_decompressed_bytes) as stream:
        for event, element in ET.iterparse(stream, events=("start", "end")):
            if event == "start":
                stack.append(element)
                continue
            if element.tag == "DescriptorRecord":
                ui = _value(element.find("DescriptorUI"))
                preferred = _value(element.find("DescriptorName/String"))
                terms = sorted({
                    _value(term.find("String"))
                    for term in element.findall(".//ConceptList/Concept/TermList/Term")
                    if _value(term.find("String"))
                } | ({preferred} if preferred else set()))
                trees = sorted({
                    _value(node) for node in element.findall(".//TreeNumberList/TreeNumber")
                    if _value(node)
                })
                if ui and preferred:
                    payload = json.dumps(
                        [ui, preferred, terms, trees], ensure_ascii=False, separators=(",", ":")
                    ).encode()
                    yield {
                        "ui": ui,
                        "preferred": preferred,
                        "terms": terms,
                        "tree_numbers": trees,
                        "sha256": hashlib.sha256(payload).hexdigest(),
                    }
                if len(stack) > 1:
                    stack[-2].remove(element)
                element.clear()
            stack.pop()


def initialize_mesh_database(connection: sqlite3.Connection) -> None:
    connection.execute(
        """CREATE TABLE IF NOT EXISTS mesh_terms (
            descriptor_ui TEXT NOT NULL,
            term TEXT NOT NULL,
            is_preferred INTEGER NOT NULL,
            tree_numbers_json TEXT NOT NULL,
            record_sha256 TEXT NOT NULL,
            PRIMARY KEY(descriptor_ui, term)
        )"""
    )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS mesh_terms_normalized ON mesh_terms(lower(term))"
    )
    connection.execute(
        """CREATE TABLE IF NOT EXISTS mesh_meta (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )"""
    )


def _version_key(version: str) -> tuple[tuple[int, int | str], ...]:
    """Natural comparison key so '2026.10' sorts after '2026.9'."""
    parts = [part for part in re.split(r"(\d+)", version.strip().lower()) if part]
    return tuple((0, int(part)) if part.isdigit() else (1, part) for part in parts)


def mesh_dictionary_version(connection: sqlite3.Connection) -> str | None:
    """Return the recorded MeSH dictionary version, or ``None`` if unversioned."""
    row = connection.execute(
        "SELECT value FROM mesh_meta WHERE key='dictionary_version'"
    ).fetchone()
    return None if row is None else str(row[0])


def ingest_mesh(
    path: str | Path,
    database: str | Path,
    *,
    dictionary_version: str | None = None,
    max_decompressed_bytes: int | None = DEFAULT_MAX_DECOMPRESSED_BYTES,
) -> dict[str, int | str]:
    """Import a staged MeSH descriptor XML file; no network access is performed.

    The import is an atomic dictionary replacement: every write happens in
    one transaction, so descriptors that disappeared from the incoming
    dictionary are removed (closing the upsert-only stale-term gap) and a
    crash mid-import leaves the previous dictionary intact. When
    ``dictionary_version`` is given it is recorded in ``mesh_meta``; a
    version that sorts before the stored one is rejected, while re-importing
    the stored version is allowed and idempotent. Versions are compared as
    plain strings, so callers should use one consistent scheme (for example
    ``2026``, ``2026a``, ``2026ab``).
    """
    source = Path(path)
    if not source.is_file():
        raise FileNotFoundError(source)
    if dictionary_version is not None and not str(dictionary_version).strip():
        raise ValueError("dictionary_version must be a non-empty string when provided")
    db = Path(database)
    db.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(db)
    records = terms = removed = 0
    try:
        with connection:
            initialize_mesh_database(connection)
            stored = mesh_dictionary_version(connection)
            if (
                dictionary_version is not None
                and stored is not None
                and _version_key(str(stored)) > _version_key(str(dictionary_version))
            ):
                raise ValueError(
                    f"refusing to replace MeSH dictionary version {stored} with "
                    f"older version {dictionary_version}"
                )
            removed = connection.execute("SELECT COUNT(*) FROM mesh_terms").fetchone()[0]
            connection.execute("DELETE FROM mesh_terms")
            for record in iter_descriptors(
                source, max_decompressed_bytes=max_decompressed_bytes
            ):
                records += 1
                for term in record["terms"]:
                    connection.execute(
                        """INSERT INTO mesh_terms VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(descriptor_ui, term) DO UPDATE SET
                        is_preferred=excluded.is_preferred,
                        tree_numbers_json=excluded.tree_numbers_json,
                        record_sha256=excluded.record_sha256""",
                        (
                            record["ui"], term, int(term == record["preferred"]),
                            json.dumps(record["tree_numbers"]), record["sha256"],
                        ),
                    )
                    terms += 1
            if records == 0:
                raise ValueError(f"No MeSH DescriptorRecord entries found in {source}")
            if dictionary_version is None:
                # The old label no longer describes the replaced content.
                if stored is not None:
                    raise ValueError(
                        f"MeSH index is versioned ({stored}); pass a dictionary version"
                    )
            else:
                connection.execute(
                    """INSERT INTO mesh_meta(key, value) VALUES ('dictionary_version', ?)
                    ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
                    (str(dictionary_version),),
                )
    finally:
        connection.close()
    result: dict[str, int | str] = {
        "descriptors": records,
        "terms": terms,
        "removed_terms": removed,
    }
    if dictionary_version is not None:
        result["dictionary_version"] = str(dictionary_version)
    return result


def expand_mesh_query(database: str | Path, query: str) -> str:
    """Expand an exact MeSH term to its preferred term and recorded synonyms.

    This is deterministic lexical expansion, not semantic inference or clinical
    synonym validation. The original query is always returned through
    :func:`spark.retrieval.build_fts_query`, so an unmatched term can never
    leak raw text into FTS5 MATCH syntax.
    """
    from spark.retrieval import build_fts_query

    cleaned = query.strip()
    if not cleaned:
        raise ValueError("query must not be empty")
    if not Path(database).is_file():
        raise ValueError("MeSH index not found; run 'spark mesh-ingest' first")
    connection = sqlite3.connect(read_only_uri(database), uri=True)
    try:
        exists = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mesh_terms'"
        ).fetchone()
        if exists is None:
            raise ValueError("MeSH index not found; run 'spark mesh-ingest' first")
        rows = connection.execute(
            """SELECT DISTINCT term FROM mesh_terms
            WHERE lower(term)=lower(?) ORDER BY lower(term), term""",
            (cleaned,),
        ).fetchall()
        if not rows:
            return build_fts_query(query)
        ui_rows = connection.execute(
            "SELECT DISTINCT descriptor_ui FROM mesh_terms WHERE lower(term)=lower(?)",
            (cleaned,),
        ).fetchall()
        identifiers = [row[0] for row in ui_rows]
        placeholders = ",".join("?" for _ in identifiers)
        expanded = connection.execute(
            f"""SELECT DISTINCT term FROM mesh_terms
            WHERE descriptor_ui IN ({placeholders}) ORDER BY lower(term), term""",
            identifiers,
        ).fetchall()
        values = list(dict.fromkeys([cleaned, *(row[0] for row in expanded)]))
        if len(values) == 1:
            return build_fts_query(query)
        return "(" + " OR ".join('"' + value.replace('"', '""') + '"' for value in values) + ")"
    finally:
        connection.close()

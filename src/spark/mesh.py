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


def _quote_fts_term(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _expand_descriptor_ids(
    connection: sqlite3.Connection,
    identifiers: list[str],
    *,
    include_descendants: bool = False,
    max_terms: int = 64,
) -> list[str]:
    placeholders = ",".join("?" for _ in identifiers)
    target_ids = list(dict.fromkeys(identifiers))
    if include_descendants:
        tree_rows = connection.execute(
            f"""SELECT DISTINCT tree_numbers_json FROM mesh_terms
            WHERE descriptor_ui IN ({placeholders})""",
            identifiers,
        ).fetchall()
        prefixes: list[str] = []
        for (raw_json,) in tree_rows:
            try:
                parsed = json.loads(raw_json or "[]")
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, list):
                for tree in parsed:
                    if isinstance(tree, str) and tree.strip():
                        prefixes.append(tree.strip())
        if prefixes:
            all_rows = connection.execute(
                "SELECT DISTINCT descriptor_ui, tree_numbers_json FROM mesh_terms"
            ).fetchall()
            for desc_ui, raw_json in all_rows:
                if desc_ui in target_ids:
                    continue
                try:
                    parsed = json.loads(raw_json or "[]")
                except json.JSONDecodeError:
                    continue
                if isinstance(parsed, list) and any(
                    isinstance(tn, str)
                    and any(tn.startswith(prefix + ".") for prefix in prefixes)
                    for tn in parsed
                ):
                    target_ids.append(desc_ui)
    ph = ",".join("?" for _ in target_ids)
    expanded = connection.execute(
        f"""SELECT DISTINCT term FROM mesh_terms
        WHERE descriptor_ui IN ({ph}) ORDER BY lower(term), term""",
        target_ids,
    ).fetchall()
    return [row[0] for row in expanded][:max_terms]


def expand_mesh_query(
    database: str | Path,
    query: str,
    *,
    match_phrases: bool = False,
    include_descendants: bool = False,
    max_terms: int = 64,
) -> str:
    """Expand MeSH terms to preferred terms, synonyms, and optional descendants.

    Default behavior (``match_phrases=False``, ``include_descendants=False``)
    preserves exact full-query matching for backward compatibility. When
    ``match_phrases=True``, longest non-overlapping MeSH phrases inside a
    multi-word query are expanded while remaining tokens stay quoted cleanly.
    """
    from spark.retrieval import build_fts_query

    cleaned = query.strip()
    if not cleaned:
        raise ValueError("query must not be empty")
    if not isinstance(max_terms, int) or isinstance(max_terms, bool) or max_terms < 1:
        raise ValueError("max_terms must be a positive integer")
    if not Path(database).is_file():
        raise ValueError("MeSH index not found; run 'spark mesh-ingest' first")
    connection = sqlite3.connect(read_only_uri(database), uri=True)
    try:
        exists = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mesh_terms'"
        ).fetchone()
        if exists is None:
            raise ValueError("MeSH index not found; run 'spark mesh-ingest' first")
        ui_rows = connection.execute(
            "SELECT DISTINCT descriptor_ui FROM mesh_terms WHERE lower(term)=lower(?)",
            (cleaned,),
        ).fetchall()
        if ui_rows:
            expanded = _expand_descriptor_ids(
                connection,
                [row[0] for row in ui_rows],
                include_descendants=include_descendants,
                max_terms=max_terms,
            )
            values = list(dict.fromkeys([cleaned, *expanded]))[:max_terms]
            if len(values) == 1:
                return build_fts_query(query)
            return "(" + " OR ".join(_quote_fts_term(value) for value in values) + ")"
        if not match_phrases:
            return build_fts_query(query)

        tokens = re.findall(r"[A-Za-z0-9\u0600-\u06FF]+", cleaned)
        if not tokens:
            return build_fts_query(query)
        clauses: list[str] = []
        idx = 0
        matched_any = False
        while idx < len(tokens):
            span_hit: tuple[int, str, list[str]] | None = None
            max_end = min(len(tokens), idx + 6)
            for end in range(max_end, idx, -1):
                phrase = " ".join(tokens[idx:end])
                phrase_uis = connection.execute(
                    "SELECT DISTINCT descriptor_ui FROM mesh_terms WHERE lower(term)=lower(?)",
                    (phrase,),
                ).fetchall()
                if phrase_uis:
                    span_hit = (end, phrase, [row[0] for row in phrase_uis])
                    break
            if span_hit is None:
                clauses.append(_quote_fts_term(tokens[idx]))
                idx += 1
            else:
                end, phrase, ids = span_hit
                expanded = _expand_descriptor_ids(
                    connection,
                    ids,
                    include_descendants=include_descendants,
                    max_terms=max_terms,
                )
                values = list(dict.fromkeys([phrase, *expanded]))[:max_terms]
                if len(values) > 1:
                    clauses.append(
                        "(" + " OR ".join(_quote_fts_term(v) for v in values) + ")"
                    )
                    matched_any = True
                else:
                    clauses.append(_quote_fts_term(phrase))
                idx = end
        if not matched_any:
            return build_fts_query(query)
        return " AND ".join(clauses)
    finally:
        connection.close()

"""PubMed editorial notices and linked article relationships.

The raw relationship metadata is retained, including relationships that do
not currently affect editorial status. Unknown RefType values are preserved
rather than silently discarded so future NLM vocabulary additions remain
auditable.
"""
from __future__ import annotations

import json
import sqlite3
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

SCHEMA = (
    """CREATE TABLE IF NOT EXISTS docs_notices (
        pmid TEXT PRIMARY KEY,
        notices_json TEXT NOT NULL
    )""",
    """CREATE TABLE IF NOT EXISTS notice_targets (
        target_pmid TEXT NOT NULL,
        source_pmid TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('retracted', 'concern', 'corrected')),
        notice_type TEXT NOT NULL,
        PRIMARY KEY (target_pmid, source_pmid, notice_type)
    )""",
    "CREATE INDEX IF NOT EXISTS notice_targets_target ON notice_targets(target_pmid)",
)

_DIRECT_STATUS = {
    "RetractionIn": "retracted",
    "RetractedandRepublishedIn": "retracted",
    "ExpressionOfConcernIn": "concern",
    "ErratumIn": "corrected",
    "CorrectedandRepublishedIn": "corrected",
    "RetractedPublication": "retracted",
}
_TARGET_STATUS = {
    "RetractionOf": "retracted",
    "RetractedandRepublishedFrom": "retracted",
    "ExpressionOfConcernFor": "concern",
    "ErratumFor": "corrected",
    "CorrectedandRepublishedFrom": "corrected",
}
_NOTICE_RECORD_STATUS = {
    "RetractionOf": "retraction_notice",
    "RetractedandRepublishedFrom": "retraction_notice",
    "ExpressionOfConcernFor": "concern_notice",
    "ErratumFor": "correction_notice",
    "RetractionNotice": "retraction_notice",
    "ExpressionOfConcern": "concern_notice",
    "PublishedErratum": "correction_notice",
}
_PUBLICATION_TYPES = {
    "Retracted Publication": "RetractedPublication",
    "Retraction Notice": "RetractionNotice",
    "Expression of Concern": "ExpressionOfConcern",
    "Published Erratum": "PublishedErratum",
}
_PRIORITY = {"retracted": 0, "concern": 1, "corrected": 2}


def _positive_pmid(value: str) -> str:
    candidate = value.strip()
    if not candidate.isascii() or not candidate.isdigit() or candidate.startswith("0"):
        return ""
    return candidate


def _element_text(node: ET.Element | None) -> str:
    if node is None:
        return ""
    return " ".join("".join(node.itertext()).split())


def extract_notices(article: ET.Element) -> list[dict[str, str]]:
    """Extract relationship and publication-type metadata from a PubmedArticle."""
    found: list[dict[str, str]] = []
    for node in article.findall("MedlineCitation/CommentsCorrectionsList/CommentsCorrections"):
        kind = (node.get("RefType") or "").strip()
        if not kind:
            continue
        found.append({
            "type": kind[:128],
            "pmid": _positive_pmid(_element_text(node.find("PMID"))),
            "source": _element_text(node.find("RefSource"))[:2048],
            "note": _element_text(node.find("Note"))[:2048],
        })

    for node in article.findall(
        "MedlineCitation/Article/PublicationTypeList/PublicationType"
    ):
        mapped = _PUBLICATION_TYPES.get(_element_text(node))
        if mapped:
            found.append({"type": mapped, "pmid": "", "source": "", "note": ""})

    unique = {
        (item["type"], item["pmid"], item["source"], item["note"]): item
        for item in found
    }
    return [unique[key] for key in sorted(unique)]


def _table_exists(connection: sqlite3.Connection, name: str) -> bool:
    return connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone() is not None


def forget(connection: sqlite3.Connection, pmid: str) -> None:
    """Remove notices authored by a deleted/replaced record, not notices about it."""
    connection.execute("DELETE FROM docs_notices WHERE pmid=?", (pmid,))
    connection.execute("DELETE FROM notice_targets WHERE source_pmid=?", (pmid,))


def store(
    connection: sqlite3.Connection, pmid: str, notices: list[dict[str, str]]
) -> None:
    """Persist a record's notices and reverse links in the caller's transaction."""
    forget(connection, pmid)
    normalized: list[dict[str, str]] = []
    seen: set[tuple[str, str, str, str]] = set()
    for raw in notices if isinstance(notices, list) else []:
        if not isinstance(raw, dict):
            continue
        kind = str(raw.get("type") or "").strip()[:128]
        if not kind:
            continue
        target = _positive_pmid(str(raw.get("pmid") or ""))
        source = " ".join(str(raw.get("source") or "").split())[:2048]
        note = " ".join(str(raw.get("note") or "").split())[:2048]
        item = {"type": kind, "pmid": target, "source": source, "note": note}
        key = (kind, target, source, note)
        if key in seen:
            continue
        seen.add(key)
        normalized.append(item)
        status = _TARGET_STATUS.get(kind)
        if status and target:
            connection.execute(
                """INSERT OR IGNORE INTO notice_targets
                   (target_pmid, source_pmid, status, notice_type)
                   VALUES (?, ?, ?, ?)""",
                (target, pmid, status, kind),
            )
    normalized.sort(key=lambda item: (item["type"], item["pmid"], item["source"], item["note"]))
    connection.execute(
        "INSERT INTO docs_notices(pmid, notices_json) VALUES (?, ?)",
        (pmid, json.dumps(normalized, ensure_ascii=False, separators=(",", ":"))),
    )


def editorial_statuses(
    connection: sqlite3.Connection, pmids: list[str]
) -> dict[str, dict[str, Any]]:
    """Resolve editorial status for many PMIDs with bounded, batched SQL queries."""
    unique_pmids = list(dict.fromkeys(str(pmid) for pmid in pmids))
    results = {pmid: {"status": "unknown", "notices": []} for pmid in unique_pmids}
    if not unique_pmids:
        return results
    if not (
        _table_exists(connection, "docs_notices")
        and _table_exists(connection, "notice_targets")
    ):
        return results

    stored: dict[str, list[dict[str, str]]] = {}
    malformed: set[str] = set()
    targets: dict[str, list[dict[str, str]]] = {}
    for offset in range(0, len(unique_pmids), 400):
        batch = unique_pmids[offset:offset + 400]
        marks = ",".join("?" for _ in batch)
        for pmid, raw_json in connection.execute(
            f"SELECT pmid, notices_json FROM docs_notices WHERE pmid IN ({marks})",
            batch,
        ):
            try:
                decoded = json.loads(raw_json)
                if not isinstance(decoded, list) or any(
                    not isinstance(item, dict) for item in decoded
                ):
                    raise ValueError("invalid notice payload")
                stored[str(pmid)] = [
                    {
                        "type": str(item.get("type") or ""),
                        "pmid": str(item.get("pmid") or ""),
                        "source": str(item.get("source") or ""),
                        "note": str(item.get("note") or ""),
                    }
                    for item in decoded
                ]
            except (TypeError, ValueError):
                malformed.add(str(pmid))
        for target_pmid, source_pmid, status, notice_type in connection.execute(
            f"""SELECT target_pmid, source_pmid, status, notice_type
                FROM notice_targets WHERE target_pmid IN ({marks})
                ORDER BY target_pmid, source_pmid, notice_type""",
            batch,
        ):
            targets.setdefault(str(target_pmid), []).append({
                "type": str(notice_type),
                "pmid": str(source_pmid),
                "source": "",
                "note": "",
                "_status": str(status),
            })

    for pmid in unique_pmids:
        own = stored.get(pmid, [])
        linked = targets.get(pmid, [])
        all_notices = own + [
            {key: value for key, value in item.items() if key != "_status"}
            for item in linked
        ]
        statuses = [
            _DIRECT_STATUS[item["type"]]
            for item in own
            if item["type"] in _DIRECT_STATUS
        ]
        statuses.extend(str(item["_status"]) for item in linked)
        if statuses:
            status = min(statuses, key=lambda value: _PRIORITY.get(value, 99))
        else:
            notice_statuses = [
                _NOTICE_RECORD_STATUS[item["type"]]
                for item in own
                if item["type"] in _NOTICE_RECORD_STATUS
            ]
            if notice_statuses:
                status = sorted(notice_statuses)[0]
            elif pmid in stored and pmid not in malformed:
                status = "no_notice"
            else:
                status = "unknown"
        results[pmid] = {"status": status, "notices": all_notices}
    return results


def editorial_status(connection: sqlite3.Connection, pmid: str) -> dict[str, Any]:
    """Return one record's editorial status; absent data remains unknown."""
    return editorial_statuses(connection, [pmid])[str(pmid)]


def backfill_notices(
    connection: sqlite3.Connection,
    source_files: list[str | Path],
) -> dict[str, int]:
    """Re-extract editorial notices for already-indexed records from source XML.

    Databases indexed before editorial-notice tracking existed have no
    ``docs_notices``/``notice_targets`` rows, so every record resolves to
    ``unknown`` — which must never be read as "healthy". Given the same
    source files the records came from, this re-extracts relationship and
    publication-type metadata and repopulates the notice tables without
    touching ``docs`` content, FTS rows or content hashes.

    Records whose PMID is not present in ``docs`` are skipped: backfill
    describes the existing index, it never imports documents. The caller owns
    the transaction (``spark notices-backfill`` commits once at the end), so a
    failure mid-file rolls the whole backfill back instead of leaving a
    partially repopulated state.
    """
    from spark.ingest import iter_pubmed_stream  # local import: avoids a cycle

    stats = {"files": 0, "articles_seen": 0, "records_updated": 0, "records_skipped": 0}
    for source in source_files:
        stats["files"] += 1
        for kind, payload in iter_pubmed_stream(source):
            if kind != "article":
                continue
            pmid = str(payload["pmid"])
            stats["articles_seen"] += 1
            exists = connection.execute(
                "SELECT 1 FROM docs WHERE pmid=?", (pmid,)
            ).fetchone()
            if exists is None:
                stats["records_skipped"] += 1
                continue
            record_notices = payload.get("_meta", {}).get("notices")
            if record_notices is None:
                record_notices = []
            store(connection, pmid, record_notices or [])
            stats["records_updated"] += 1
    return stats

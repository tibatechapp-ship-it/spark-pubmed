"""Read-only validation that frozen E0 anchor PMIDs exist in an imported SQLite corpus.

This check proves record presence and FTS row presence only. It deliberately
does not claim that the stored metadata matches the restricted metadata
checksums: the current docs schema does not retain every field in that
canonical checksum (publication types, year and journal).
"""
from __future__ import annotations

import csv
import re
import sqlite3
from pathlib import Path
from typing import Any

_ANCHOR_SPLIT = re.compile(r"[\s,;]+")


def _read_csv(path: str | Path, required: set[str]) -> list[dict[str, str]]:
    source = Path(path)
    if not source.is_file():
        raise ValueError(f"CSV file not found: {source}")
    with source.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None or not required.issubset(reader.fieldnames):
            missing = sorted(required - set(reader.fieldnames or []))
            raise ValueError(f"{source} is missing required columns: {missing}")
        rows = list(reader)
    if any(None in row or any(value is None for value in row.values()) for row in rows):
        raise ValueError(f"{source} contains a row with the wrong number of columns")
    return rows


def validate_e0_corpus(
    database: str | Path,
    queries_csv: str | Path,
    candidate_pool_csv: str | Path,
) -> dict[str, Any]:
    """Check all E0 anchor PMIDs against docs and docs_fts in a read-only DB."""
    db_path = Path(database).expanduser().resolve()
    if not db_path.is_file():
        raise ValueError(f"SQLite database not found: {db_path}")

    query_rows = _read_csv(
        queries_csv, {"query_id", "eligibility_status", "anchor_pmids_restricted"}
    )
    pool_rows = _read_csv(candidate_pool_csv, {"query_id", "pmid"})

    anchors_by_query: dict[str, set[str]] = {}
    for row in query_rows:
        if row["eligibility_status"].strip() != "eligible":
            continue
        query_id = row["query_id"].strip()
        if not query_id or query_id in anchors_by_query:
            raise ValueError(f"empty or duplicate eligible query_id: {query_id!r}")
        raw = row["anchor_pmids_restricted"].strip()
        anchors = {token for token in _ANCHOR_SPLIT.split(raw) if token}
        if not anchors or any(not pmid.isdigit() for pmid in anchors):
            raise ValueError(f"query {query_id} has missing or invalid restricted anchor PMIDs")
        anchors_by_query[query_id] = anchors

    if not anchors_by_query:
        raise ValueError("query file contains no eligible queries")

    pool_by_query: dict[str, set[str]] = {}
    seen_pairs: set[tuple[str, str]] = set()
    for row in pool_rows:
        query_id, pmid = row["query_id"].strip(), row["pmid"].strip()
        if query_id not in anchors_by_query:
            raise ValueError(f"candidate pool references unknown eligible query: {query_id!r}")
        if not pmid.isdigit():
            raise ValueError(f"candidate pool contains invalid PMID: {pmid!r}")
        pair = (query_id, pmid)
        if pair in seen_pairs:
            raise ValueError(f"duplicate candidate-pool pair: {query_id}/{pmid}")
        seen_pairs.add(pair)
        pool_by_query.setdefault(query_id, set()).add(pmid)

    if pool_by_query != anchors_by_query:
        missing_pairs = sorted(
            (query_id, pmid)
            for query_id, pmids in anchors_by_query.items()
            for pmid in pmids - pool_by_query.get(query_id, set())
        )
        extra_pairs = sorted(
            (query_id, pmid)
            for query_id, pmids in pool_by_query.items()
            for pmid in pmids - anchors_by_query.get(query_id, set())
        )
        raise ValueError(
            "candidate pool does not exactly match the restricted anchor set; "
            f"missing_pairs={missing_pairs[:10]}, extra_pairs={extra_pairs[:10]}"
        )

    all_pmids = sorted({pmid for pmids in anchors_by_query.values() for pmid in pmids})
    present_docs: set[str] = set()
    present_fts: set[str] = set()
    uri = f"{db_path.as_uri()}?mode=ro"
    connection = sqlite3.connect(uri, uri=True)
    try:
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type IN ('table', 'view')"
            )
        }
        if "docs" not in tables or "docs_fts" not in tables:
            raise ValueError("database must contain both docs and docs_fts tables")
        doc_columns = {row[1] for row in connection.execute("PRAGMA table_info(docs)")}
        fts_columns = {row[1] for row in connection.execute("PRAGMA table_info(docs_fts)")}
        if "pmid" not in doc_columns or "pmid" not in fts_columns:
            raise ValueError("docs and docs_fts must both expose a pmid column")

        use_rowid = False
        if "spark_meta" in tables:
            flag = connection.execute(
                "SELECT value FROM spark_meta WHERE key='fts_rowid_is_pmid'"
            ).fetchone()
            use_rowid = flag is not None and str(flag[0]) == "1"

        for start in range(0, len(all_pmids), 500):
            batch = all_pmids[start : start + 500]
            placeholders = ",".join("?" for _ in batch)
            present_docs.update(
                row[0]
                for row in connection.execute(
                    f"SELECT pmid FROM docs WHERE pmid IN ({placeholders})", batch
                )
            )
            if use_rowid:
                batch_set = set(batch)
                rowids = [int(pmid) for pmid in batch if pmid.isdigit() and int(pmid) > 0]
                if rowids:
                    rowid_placeholders = ",".join("?" for _ in rowids)
                    present_fts.update(
                        str(row[0])
                        for row in connection.execute(
                            f"SELECT pmid FROM docs_fts WHERE rowid IN ({rowid_placeholders})",
                            rowids,
                        )
                        if str(row[0]) in batch_set
                    )
            else:
                present_fts.update(
                    row[0]
                    for row in connection.execute(
                        f"SELECT pmid FROM docs_fts WHERE pmid IN ({placeholders})", batch
                    )
                )
    finally:
        connection.close()

    missing_docs = sorted(set(all_pmids) - present_docs)
    missing_fts = sorted(set(all_pmids) - present_fts)
    per_query = {
        query_id: {
            "anchor_count": len(pmids),
            "present_in_docs": len(pmids & present_docs),
            "missing_from_docs": sorted(pmids - present_docs),
            "present_in_fts": len(pmids & present_fts),
            "missing_from_fts": sorted(pmids - present_fts),
        }
        for query_id, pmids in sorted(anchors_by_query.items())
    }
    return {
        "ok": not missing_docs and not missing_fts,
        "database": str(db_path),
        "query_count": len(anchors_by_query),
        "anchor_pair_count": len(seen_pairs),
        "unique_anchor_pmid_count": len(all_pmids),
        "docs_present_count": len(present_docs),
        "fts_present_count": len(present_fts),
        "missing_from_docs": missing_docs,
        "missing_from_fts": missing_fts,
        "metadata_checksums_verified": False,
        "metadata_checksum_limitation": (
            "The current docs schema does not retain publication types, year and journal; "
            "this command verifies PMID presence and FTS presence only."
        ),
        "per_query": per_query,
    }

"""Run a PMCID-native TREC CDS 2015 BM25 evaluation over the official PMC snapshot."""
from __future__ import annotations

import argparse
import hashlib
import json
import platform
import re
import sqlite3
import sys
import time
import xml.etree.ElementTree as ET
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from spark import eval_harness
from spark.retrieval import build_fts_query, build_fts_query_relaxed
from spark.xml_guard import guard

# Sibling module holding the pinned collection identity shared by the three
# TREC PMC tools; bootstrapped because the script runs as a plain file.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from trec_cds_pmc_contract import (  # noqa: E402
    EXPECTED_ARTICLES,
    is_numeric_pmcid,
    peak_rss_bytes,
)

NIST = "https://trec.nist.gov/data/clinical/"
TOPICS_URL = NIST + "topics-2015-A.xml"
QRELS_URL = NIST + "qrels-treceval-2015.txt"
EXPECTED_TOPICS = 30
EXPECTED_QRELS_JUDGMENTS = 37_807  # organizer-published Task A qrels count; runbook records source
EXPECTED_DOCS = EXPECTED_ARTICLES  # organizers' article count; see trec_cds_pmc_contract
RUN_NAME = "sparkpmc"
TOKEN_RE = re.compile(r"\S+")


class TrecPmcEvalError(RuntimeError):
    """Raised when the evaluation inputs or indexed corpus are incomplete."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _logical_corpus_sha256(connection: sqlite3.Connection) -> str:
    """Hash indexed document content independent of SQLite WAL/page layout."""
    digest = hashlib.sha256()
    cursor = connection.execute(
        """SELECT pmcid, title, abstract, body, doc_sha256, embedded_pmcid, source_bundle
           FROM pmc_docs ORDER BY pmcid"""
    )
    while rows := cursor.fetchmany(1000):
        for row in rows:
            for value in row:
                payload = str(value).encode("utf-8")
                digest.update(len(payload).to_bytes(8, "big"))
                digest.update(payload)
    return digest.hexdigest()


def _pmcid_set_sha256(connection: sqlite3.Connection) -> str:
    """Fingerprint sorted numeric PMCIDs using the importer’s canonical encoding."""
    digest = hashlib.sha256()
    cursor = connection.execute("SELECT pmcid FROM pmc_docs ORDER BY pmcid")
    while rows := cursor.fetchmany(1000):
        for (pmcid,) in rows:
            digest.update(str(pmcid).encode("ascii"))
            digest.update(b"\n")
    return digest.hexdigest()


def _verify_qrels_membership(
    connection: sqlite3.Connection, qrels: dict[str, dict[str, int]]
) -> None:
    """Reject judgments whose PMCID is absent from the indexed collection."""
    connection.execute(
        "CREATE TEMP TABLE IF NOT EXISTS _spark_qrels_docs (pmcid TEXT PRIMARY KEY)"
    )
    connection.execute("DELETE FROM _spark_qrels_docs")
    identifiers = sorted({pmcid for judgments in qrels.values() for pmcid in judgments})
    connection.executemany(
        "INSERT INTO _spark_qrels_docs(pmcid) VALUES (?)",
        ((pmcid,) for pmcid in identifiers),
    )
    missing = connection.execute(
        """SELECT q.pmcid FROM _spark_qrels_docs AS q
           LEFT JOIN pmc_docs AS d ON d.pmcid = q.pmcid
           WHERE d.pmcid IS NULL ORDER BY q.pmcid LIMIT 20"""
    ).fetchall()
    if missing:
        count = connection.execute(
            """SELECT COUNT(*) FROM _spark_qrels_docs AS q
               LEFT JOIN pmc_docs AS d ON d.pmcid = q.pmcid
               WHERE d.pmcid IS NULL"""
        ).fetchone()[0]
        sample = [row[0] for row in missing]
        raise TrecPmcEvalError(
            f"qrels contain {count} judged PMCIDs absent from the indexed corpus; "
            f"first missing IDs: {sample}"
        )


def _verify_fts_integrity(connection: sqlite3.Connection) -> None:
    """Run FTS5's external-content integrity check without persisting changes."""
    try:
        connection.execute(
            "INSERT INTO pmc_fts(pmc_fts, rank) VALUES ('integrity-check', 1)"
        )
    except sqlite3.DatabaseError as exc:
        raise TrecPmcEvalError(f"FTS5 integrity check failed: {exc}") from exc


def _storage_footprint(database: Path) -> dict[str, Any]:
    """On-disk size of the evaluated store; the FTS5 index lives inside the main file."""
    sizes: dict[str, Any] = {
        "database_bytes": database.stat().st_size if database.exists() else 0
    }
    for suffix, key in (("-wal", "wal_bytes"), ("-shm", "shm_bytes")):
        sidecar = Path(str(database) + suffix)
        sizes[key] = sidecar.stat().st_size if sidecar.exists() else 0
    return sizes


def _parse_topics_xml(path: Path) -> ET.Element:
    """Parse the NIST topics file behind the same fail-closed entity guard as every other XML input."""
    with path.open("rb") as stream, guard(stream) as safe_stream:
        return ET.parse(safe_stream).getroot()


def load_topics(path: Path) -> list[dict[str, str]]:
    try:
        root = _parse_topics_xml(path)
    except (ET.ParseError, ValueError) as exc:
        raise TrecPmcEvalError(f"invalid or unsafe official topics XML {path}: {exc}") from exc
    topics: list[dict[str, str]] = []
    for node in root.iter():
        if node.tag.rsplit("}", 1)[-1] != "topic":
            continue
        number = (node.attrib.get("number") or "").strip()
        if not is_numeric_pmcid(number):
            raise TrecPmcEvalError(f"invalid topic number in official topics XML: {number!r}")
        summary = ""
        for child in node:
            if child.tag.rsplit("}", 1)[-1] == "summary":
                summary = " ".join("".join(child.itertext()).split())
                break
        if number:
            topics.append({"number": number, "summary": summary})
    if len(topics) != EXPECTED_TOPICS:
        raise TrecPmcEvalError(
            f"expected {EXPECTED_TOPICS} official topics, found {len(topics)}"
        )
    if any(not topic["summary"] for topic in topics):
        raise TrecPmcEvalError("official topic set contains an empty summary")
    if len({topic["number"] for topic in topics}) != len(topics):
        raise TrecPmcEvalError("official topic numbers are not unique")
    return topics


def load_qrels(path: Path) -> dict[str, dict[str, int]]:
    qrels: dict[str, dict[str, int]] = {}
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except UnicodeDecodeError as exc:
        raise TrecPmcEvalError(f"qrels file is not valid UTF-8: {path}") from exc
    for line_number, line in enumerate(lines, 1):
        fields = line.split()
        if not fields:
            continue
        if len(fields) != 4:
            raise TrecPmcEvalError(f"invalid qrels row at line {line_number}")
        topic_id, _iteration, pmcid, relevance = fields
        if not is_numeric_pmcid(topic_id):
            raise TrecPmcEvalError(f"invalid topic ID at line {line_number}: {topic_id}")
        if not is_numeric_pmcid(pmcid):
            raise TrecPmcEvalError(
                f"qrels document ID must be numeric PMCID at line {line_number}: {pmcid}"
            )
        try:
            label = int(relevance)
        except ValueError as exc:
            raise TrecPmcEvalError(f"invalid relevance at line {line_number}") from exc
        if label not in (0, 1, 2):
            raise TrecPmcEvalError(
                f"unsupported relevance label at line {line_number}: {label}"
            )
        topic_judgments = qrels.setdefault(topic_id, {})
        if pmcid in topic_judgments:
            raise TrecPmcEvalError(
                f"duplicate qrels judgment at line {line_number}: {topic_id}/{pmcid}"
            )
        topic_judgments[pmcid] = label
    if not qrels:
        raise TrecPmcEvalError("qrels file is empty")
    return qrels


def run_evaluation(
    database: Path,
    topics_path: Path,
    qrels_path: Path,
    output_dir: Path,
    *,
    limit: int = 1000,
    mode: str = "or",
) -> dict[str, Any]:
    if not 1 <= limit <= 1000:
        raise ValueError("limit must be between 1 and 1000")
    if mode not in {"and", "or"}:
        raise ValueError("mode must be 'and' or 'or'")
    topics = load_topics(topics_path)
    qrels = load_qrels(qrels_path)
    topic_ids = {topic["number"] for topic in topics}
    if topic_ids != set(qrels):
        raise TrecPmcEvalError(
            f"topic/qrels mismatch: topics_without_qrels={sorted(topic_ids - set(qrels))}, "
            f"qrels_without_topics={sorted(set(qrels) - topic_ids)}"
        )
    judgment_count = sum(len(items) for items in qrels.values())
    if judgment_count != EXPECTED_QRELS_JUDGMENTS:
        raise TrecPmcEvalError(
            f"official qrels judgment count mismatch: {judgment_count} != "
            f"{EXPECTED_QRELS_JUDGMENTS}"
        )
    started = time.perf_counter()
    query_builder = build_fts_query_relaxed if mode == "or" else build_fts_query
    rankings: dict[str, list[str]] = {}
    run_lines: list[str] = []
    # BEGIN IMMEDIATE prevents concurrent writers while FTS integrity,
    # corpus identity, qrels membership, and retrieval use one stable snapshot.
    # FTS5's integrity-check command validates the external-content index.
    with closing(sqlite3.connect(f"file:{database}?mode=rw", uri=True)) as connection:
        connection.execute("BEGIN IMMEDIATE")
        _verify_fts_integrity(connection)
        _verify_qrels_membership(connection, qrels)
        docs = connection.execute("SELECT COUNT(*) FROM pmc_docs").fetchone()[0]
        fts = connection.execute("SELECT COUNT(*) FROM pmc_fts").fetchone()[0]
        corpus_meta = dict(connection.execute("SELECT key, value FROM pmc_corpus_meta"))
        if (
            corpus_meta.get("snapshot_date") != "2014-01-21"
            or corpus_meta.get("official_document_count") != str(EXPECTED_DOCS)
            or not corpus_meta.get("source_manifest_sha256")
            or not corpus_meta.get("source_identity_sha256")
            or not corpus_meta.get("official_pmcid_list_sha256")
            or not corpus_meta.get("official_pmcid_set_sha256")
            or not corpus_meta.get("logical_content_sha256")
        ):
            raise TrecPmcEvalError(
                "database is missing the verified TREC CDS 2015 corpus identity"
            )
        if docs != EXPECTED_DOCS or fts != docs:
            raise TrecPmcEvalError(
                f"full-corpus gate failed: pmc_docs={docs}, pmc_fts={fts}, "
                f"expected={EXPECTED_DOCS}"
            )
        pmcid_set_sha256 = _pmcid_set_sha256(connection)
        if pmcid_set_sha256 != corpus_meta["official_pmcid_set_sha256"]:
            raise TrecPmcEvalError(
                "indexed PMCID set no longer matches the inventory fingerprint captured at ingestion"
            )
        logical_corpus_sha256 = _logical_corpus_sha256(connection)
        if logical_corpus_sha256 != corpus_meta["logical_content_sha256"]:
            raise TrecPmcEvalError(
                "indexed document content changed after verified ingestion"
            )
        gate_seconds = time.perf_counter() - started
        for topic in topics:
            query = topic["summary"]
            if len(TOKEN_RE.findall(query)) > 64:
                raise TrecPmcEvalError(
                    f"topic {topic['number']} exceeds SPARK's 64-token query limit"
                )
            expression = query_builder(query)
            rows = connection.execute(
                """SELECT pmcid, bm25(pmc_fts) AS score
                   FROM pmc_fts
                   WHERE pmc_fts MATCH ?
                   ORDER BY score ASC, pmcid ASC
                   LIMIT ?""",
                (expression, limit),
            ).fetchall()
            ids = [str(row[0]) for row in rows]
            rankings[topic["number"]] = ids
            for rank, (pmcid, score) in enumerate(rows, 1):
                run_lines.append(
                    f"{topic['number']} Q0 {pmcid} {rank} {-float(score):.12g} {RUN_NAME}"
                )
        connection.commit()
        storage = _storage_footprint(database)
    search_seconds = time.perf_counter() - started - gate_seconds
    metrics = eval_harness.evaluate_trec_run(rankings, qrels)
    crosscheck = eval_harness.crosscheck_with_ir_measures(rankings, qrels)
    if crosscheck is None:
        raise TrecPmcEvalError(
            "install the evaluation extra (pip install -e '.[eval]') for independent metric cross-check"
        )
    if not crosscheck["match"]:
        raise TrecPmcEvalError(
            f"SPARK and ir-measures nDCG cross-check disagreed: {crosscheck}"
        )
    output_dir.mkdir(parents=True, exist_ok=True)
    run_path = output_dir / f"run-{mode}.trec"
    run_tmp = run_path.with_suffix(".trec.tmp")
    run_tmp.write_text("\n".join(run_lines) + "\n", encoding="utf-8")
    run_tmp.replace(run_path)
    report = {
        "evaluation": "TREC CDS 2015 Task A, official PMC 2014-01-21 snapshot",
        "corpus_documents": EXPECTED_DOCS,
        "document_key": "numeric PMCID; no PMCID-to-PMID remapping",
        "snapshot_date": "2014-01-21",
        "source_manifest_sha256": corpus_meta["source_manifest_sha256"],
        "source_identity_sha256": corpus_meta["source_identity_sha256"],
        "official_pmcid_list_sha256": corpus_meta["official_pmcid_list_sha256"],
        "query_field": "summary",
        "query_mode": mode,
        "ranking_depth": limit,
        "run_name": RUN_NAME,
        "official_pmcid_set_sha256": corpus_meta["official_pmcid_set_sha256"],
        "topics": len(topics),
        "qrels_topics": len(qrels),
        "judgments": sum(len(items) for items in qrels.values()),
        "metrics": metrics,
        "ir_measures_crosscheck": crosscheck,
        "runfile": run_path.name,
        "inputs": {
            "topics": {"path": str(topics_path), "sha256": _sha256(topics_path)},
            "qrels": {"path": str(qrels_path), "sha256": _sha256(qrels_path)},
            "database": {
                "path": str(database),
                "logical_content_sha256": logical_corpus_sha256,
                "hash_method": "ordered UTF-8 length-prefixed document fields; WAL-independent",
            },
        },
        "runtime": {
            "python": sys.version,
            "platform": platform.platform(),
            "generated_at_utc": datetime.now(UTC).isoformat(),
        },
        "resources": {
            "gate_seconds": round(gate_seconds, 3),
            "search_seconds": round(search_seconds, 3),
            "peak_rss_bytes": peak_rss_bytes(),
            "storage": storage,
        },
    }
    metrics_path = output_dir / f"metrics-{mode}.json"
    temporary = metrics_path.with_suffix(".json.tmp")
    temporary.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(metrics_path)
    freeze = {
        "schema": "spark.trec-cds-run-freeze/v1",
        "evaluation": report["evaluation"],
        "corpus_documents": EXPECTED_DOCS,
        "document_key": report["document_key"],
        "snapshot_date": report["snapshot_date"],
        "source_manifest_sha256": report["source_manifest_sha256"],
        "source_identity_sha256": report["source_identity_sha256"],
        "official_pmcid_list_sha256": report["official_pmcid_list_sha256"],
        "official_pmcid_set_sha256": report["official_pmcid_set_sha256"],
        "logical_content_sha256": logical_corpus_sha256,
        "query_field": report["query_field"],
        "run_name": RUN_NAME,
        "topics": len(topics),
        "judgments": report["judgments"],
        "query_mode": mode,
        "ranking_depth": limit,
        "metrics": metrics,
        "artifacts": {
            "topics": {"path": str(topics_path), "sha256": _sha256(topics_path)},
            "qrels": {"path": str(qrels_path), "sha256": _sha256(qrels_path)},
            "database": {
                "path": str(database),
                "logical_content_sha256": logical_corpus_sha256,
                "hash_method": "ordered UTF-8 length-prefixed document fields; WAL-independent",
            },
            "runfile": {"path": str(run_path), "sha256": _sha256(run_path)},
            "metrics": {"path": str(metrics_path), "sha256": _sha256(metrics_path)},
        },
        "metrics_crosscheck": crosscheck,
    }
    freeze_path = output_dir / f"freeze-{mode}.json"
    freeze_tmp = freeze_path.with_suffix(".json.tmp")
    freeze_tmp.write_text(json.dumps(freeze, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    freeze_tmp.replace(freeze_path)
    report["freeze_manifest"] = freeze_path.name
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--topics", type=Path, required=True)
    parser.add_argument("--qrels", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--limit", type=int, default=1000)
    parser.add_argument("--mode", choices=("and", "or"), default="or")
    args = parser.parse_args(argv)
    try:
        result = run_evaluation(
            args.db, args.topics, args.qrels, args.output_dir,
            limit=args.limit, mode=args.mode,
        )
    except (TrecPmcEvalError, OSError, sqlite3.Error, ValueError) as exc:
        parser.exit(2, f"error: {exc}\n")
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

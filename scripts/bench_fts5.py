"""FTS5 engine-level scale benchmark for the AC-3.3 decision gate.

Methodology (documented in docs/adr/ADR-0003): the gate compares ENGINE
ingest/latency, so each engine is driven through its native bulk path over the
same 1M-record synthetic corpus:

  - FTS5: plain SQLite database (docs + standalone docs_fts), executemany
    batches of 5,000 rows, synchronous=NORMAL + 64MB page cache during the
    bulk load (durability for the shipped coordinator path is unchanged: the
    snapshot gate fsyncs at promotion; this benchmark measures the engine).
  - tantivy: its own IndexWriter bulk path (see bench_tantivy.py).

Measures: build wall time, peak RSS, index size, query latency p50/p95 over
the 30 token-normalized CDS-2015 topic summaries (OR semantics, top-100), and
nDCG@10 over the real judged pool embedded in the corpus (real qrels).
"""
from __future__ import annotations

import gzip
import json
import re
import resource
import sqlite3
import statistics
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path

_SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(_SCRIPT_DIR))
sys.path.insert(0, str(_SCRIPT_DIR.parent / "src"))

from e0_common import ARTIFACTS_DIR, BUILD  # noqa: E402

FULLJUDGED_DIR = BUILD.parent / "spark-pubmed/docs/e0/results/e0-fulljudged-2026-12-26"
from spark import eval_harness  # noqa: E402
from spark.ingest import initialize_database  # noqa: E402
from spark.retrieval import search  # noqa: E402

CORPUS = BUILD / "corpus-scale/ingest"
DATABASE = BUILD / "benchmarks/fts5-scale-1m.sqlite3"
BENCHMARKS = BUILD / "benchmarks"
TOKEN_RE = re.compile(r"[A-Za-z0-9]+")
BATCH = 5000


def normalize_query(text: str) -> str:
    seen: list[str] = []
    for token in TOKEN_RE.findall(text):
        token = token.casefold()
        if token not in seen:
            seen.append(token)
    return " ".join(seen[:64])


def main() -> int:
    DATABASE.parent.mkdir(parents=True, exist_ok=True)
    if DATABASE.exists():
        DATABASE.unlink()
    connection = sqlite3.connect(DATABASE)
    connection.executescript(
        "PRAGMA synchronous=NORMAL; PRAGMA cache_size=-65536;"  # 64MB page cache
    )
    initialize_database(connection)

    files = sorted(CORPUS.glob("pubmed98n*.xml.gz"))
    print(f"bulk-ingesting {len(files)} files ({len(files) * 100000} docs) engine-level", flush=True)
    build_start = time.perf_counter()
    docs_seen = 0
    for file_index, file in enumerate(files, start=1):
        doc_rows: list[tuple] = []
        fts_rows: list[tuple] = []
        stack: list[ET.Element] = []
        from spark import xml_guard

        with gzip.open(file, "rb") as stream:
            for event, element in ET.iterparse(xml_guard.guard(stream), events=("start", "end")):
                if event == "start":
                    stack.append(element)
                    continue
                if element.tag == "PubmedArticle":
                    from spark.ingest import _record

                    record = _record(element)
                    if len(stack) > 1:
                        stack[-2].remove(element)
                    element.clear()
                    stack.pop()
                    if record is None:
                        continue
                    pmid = str(record["pmid"])
                    title = str(record["title"])
                    abstract = str(record["abstract"])
                    doi = str(record["doi"])
                    pmcid = str(record["pmcid"])
                    mesh = list(record["mesh"])
                    payload = json.dumps(
                        [pmid, title, abstract, doi, pmcid, mesh],
                        ensure_ascii=False, separators=(",", ":"),
                    ).encode()
                    doc_rows.append((
                        pmid, title, abstract, doi, pmcid,
                        json.dumps(mesh, ensure_ascii=False, separators=(",", ":")),
                        __import__("hashlib").sha256(payload).hexdigest(),
                    ))
                    fts_rows.append((pmid, title, abstract, " ".join(mesh)))
                    docs_seen += 1
                    if len(doc_rows) >= BATCH:
                        _flush(connection, doc_rows, fts_rows)
                        doc_rows, fts_rows = [], []
                    continue
                stack.pop()
        _flush(connection, doc_rows, fts_rows)
        connection.commit()
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
        print(f"file {file_index:02d}: committed ({docs_seen} docs, peak_rss={peak:.0f}MB)", flush=True)
    build_seconds = time.perf_counter() - build_start
    peak_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    connection.execute("PRAGMA synchronous=FULL")
    connection.commit()
    connection.close()
    index_bytes = DATABASE.stat().st_size + (
        DATABASE.with_suffix(DATABASE.suffix + "-wal").stat().st_size
        if DATABASE.with_suffix(DATABASE.suffix + "-wal").exists() else 0
    )

    topics = eval_harness.load_cds_topics(
        ARTIFACTS_DIR.parent / "e0-sample-2026-12-26/topics-cds2015-e0.xml"
    )
    qrels = eval_harness.load_trec_qrels(FULLJUDGED_DIR / "qrels-cds2015-fulljudged.txt")
    rankings: dict[str, list[str]] = {}
    latencies: list[float] = []
    for topic in topics:
        query = normalize_query(topic.get("summary", ""))
        start = time.perf_counter()
        rows = search(str(DATABASE), query, 100, match="any")
        latencies.append((time.perf_counter() - start) * 1000.0)
        rankings[topic["number"]] = [str(row["pmid"]) for row in rows]
    latencies.sort()

    metrics = eval_harness.evaluate_trec_run(rankings, qrels)
    crosscheck = eval_harness.crosscheck_with_ir_measures(rankings, qrels)

    report = {
        "engine": "sqlite-fts5 (bm25, unicode61, engine-level bulk path)",
        "docs_ingested": docs_seen,
        "build_seconds_total": round(build_seconds, 1),
        "ingest_docs_per_second": round(docs_seen / build_seconds, 1),
        "peak_rss_mb": round(peak_rss, 1),
        "index_size_mb": round(index_bytes / (1024 * 1024), 1),
        "latency_ms_p50": round(statistics.median(latencies), 1),
        "latency_ms_p95": round(latencies[int(0.95 * len(latencies)) - 1], 1),
        "latency_ms_max": round(latencies[-1], 1),
        "metrics": metrics,
        "ir_measures_crosscheck": crosscheck,
    }
    (BENCHMARKS / "fts5-scale.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps(report, indent=2), flush=True)
    return 0


def _flush(connection: sqlite3.Connection, doc_rows: list, fts_rows: list) -> None:
    if doc_rows:
        connection.executemany(
            "INSERT OR REPLACE INTO docs(pmid,title,abstract,doi,pmcid,mesh_json,content_sha256) "
            "VALUES (?,?,?,?,?,?,?)",
            doc_rows,
        )
        connection.executemany(
            "INSERT INTO docs_fts(pmid,title,abstract,mesh) VALUES (?,?,?,?)",
            fts_rows,
        )


if __name__ == "__main__":
    sys.exit(main())

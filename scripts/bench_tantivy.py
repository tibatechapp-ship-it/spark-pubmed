"""Tantivy scale benchmark for the AC-3.3 decision gate (same fixture as FTS5).

Builds a tantivy 0.27 index over the SAME 1M-record synthetic corpus, measures
build time, peak RSS and index size, then runs the SAME 30 token-normalized
CDS-2015 topic queries (OR semantics, top-100) to measure latency and nDCG@10
over the real judged pool embedded in the corpus.

Text fields are indexed-only (pmid is the stored field): tantivy would replace
the FTS5 search index while the docs table stays the storage layer, so this is
the comparable configuration.
"""
from __future__ import annotations

import gzip
import json
import re
import resource
import shutil
import statistics
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path

_SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(_SCRIPT_DIR))
sys.path.insert(0, str(_SCRIPT_DIR.parent / "src"))

import tantivy  # noqa: E402
from e0_common import ARTIFACTS_DIR, BUILD  # noqa: E402

FULLJUDGED_DIR = BUILD.parent / "spark-pubmed/docs/e0/results/e0-fulljudged-2026-12-26"
from spark import eval_harness  # noqa: E402

CORPUS = BUILD / "corpus-scale/ingest"
INDEX_DIR = BUILD / "scale-tantivy"
BENCHMARKS = BUILD / "benchmarks"
TOKEN_RE = re.compile(r"[A-Za-z0-9]+")


def normalize_query(text: str) -> list[str]:
    seen: list[str] = []
    for token in TOKEN_RE.findall(text):
        token = token.casefold()
        if token not in seen:
            seen.append(token)
    return seen[:64]


def main() -> int:
    if INDEX_DIR.exists():
        shutil.rmtree(INDEX_DIR)
    INDEX_DIR.mkdir(parents=True)
    schema_builder = tantivy.SchemaBuilder()
    schema_builder.add_text_field("pmid", stored=True, tokenizer_name="en_stem")
    schema_builder.add_text_field("title", stored=False, tokenizer_name="en_stem")
    schema_builder.add_text_field("abstract", stored=False, tokenizer_name="en_stem")
    schema = schema_builder.build()
    index = tantivy.Index(schema, path=str(INDEX_DIR))
    writer = index.writer(heap_size=300_000_000, num_threads=1)

    files = sorted(CORPUS.glob("pubmed98n*.xml.gz"))
    print(f"indexing {len(files)} files into tantivy", flush=True)
    build_start = time.perf_counter()
    docs_indexed = 0
    for file_index, file in enumerate(files, start=1):
        from spark import xml_guard

        with gzip.open(file, "rb") as stream:
            root = ET.parse(xml_guard.guard(stream)).getroot()
        for article in root.iter("PubmedArticle"):
            pmid = article.findtext("MedlineCitation/PMID") or ""
            title = article.findtext("MedlineCitation/Article/ArticleTitle") or ""
            abstract = article.findtext("MedlineCitation/Article/Abstract/AbstractText") or ""
            document = tantivy.Document()
            document.add_text("pmid", pmid)
            document.add_text("title", title)
            document.add_text("abstract", abstract)
            writer.add_document(document)
            docs_indexed += 1
        writer.commit()
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
        print(f"file {file_index:02d}: committed ({docs_indexed} docs, peak_rss={peak:.0f}MB)", flush=True)
    build_seconds = time.perf_counter() - build_start
    writer.wait_merging_threads()
    peak_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    index.reload()

    index_size = sum(p.stat().st_size for p in INDEX_DIR.rglob("*") if p.is_file())
    searcher = index.searcher()
    topics = eval_harness.load_cds_topics(
        ARTIFACTS_DIR.parent / "e0-sample-2026-12-26/topics-cds2015-e0.xml"
    )
    qrels = eval_harness.load_trec_qrels(FULLJUDGED_DIR / "qrels-cds2015-fulljudged.txt")

    rankings: dict[str, list[str]] = {}
    latencies: list[float] = []
    for topic in topics:
        tokens = normalize_query(topic.get("summary", ""))
        query_text = " OR ".join(tokens)
        query = index.parse_query(query_text, ["title", "abstract"])
        start = time.perf_counter()
        result = searcher.search(query, 100)
        hits: list[str] = []
        for _score, address in result.hits:
            document = searcher.doc(address)
            pmid = document.get_first("pmid")
            if pmid:
                hits.append(str(pmid))
        latencies.append((time.perf_counter() - start) * 1000.0)
        rankings[topic["number"]] = hits
    latencies.sort()

    metrics = eval_harness.evaluate_trec_run(rankings, qrels)
    crosscheck = eval_harness.crosscheck_with_ir_measures(rankings, qrels)

    report = {
        "engine": "tantivy 0.27 (en_stem tokenizer, OR semantics)",
        "docs_indexed": docs_indexed,
        "build_seconds_total": round(build_seconds, 1),
        "peak_rss_mb": round(peak_rss, 1),
        "index_size_mb": round(index_size / (1024 * 1024), 1),
        "latency_ms_p50": round(statistics.median(latencies), 1),
        "latency_ms_p95": round(latencies[int(0.95 * len(latencies)) - 1], 1),
        "latency_ms_max": round(latencies[-1], 1),
        "metrics": metrics,
        "ir_measures_crosscheck": crosscheck,
    }
    BENCHMARKS.mkdir(parents=True, exist_ok=True)
    (BENCHMARKS / "tantivy-scale.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps({k: v for k, v in report.items() if "per_run" not in k}, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

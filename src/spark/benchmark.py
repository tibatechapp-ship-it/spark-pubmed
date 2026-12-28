"""Reproducible end-to-end benchmark harness for SPARK.

Measures ingest throughput, storage footprint, query latency percentiles
(min/p50/p95/p99/max) and integrity-gate speed on a deterministic synthetic
corpus mixing English articles, structured abstracts, Arabic records and
bibliographic metadata. Zero external dependencies.
"""
from __future__ import annotations

import gzip
import math
import platform
import sqlite3
import tempfile
import time
from contextlib import closing
from pathlib import Path
from typing import Any
from xml.parsers import expat

from spark import __version__, integrity, retrieval, snapshot_manager, update_coordinator
from spark.provenance import read_only_uri

_TOPICS = (
    ("diabetes", "insulin", "glycemic control", "Endocrinology"),
    ("hypertension", "amlodipine", "blood pressure", "Cardiology"),
    ("asthma", "inhaled corticosteroid", "airway inflammation", "Pulmonology"),
    ("sepsis", "early resuscitation", "lactate clearance", "Critical Care"),
    ("melanoma", "checkpoint inhibitor", "overall survival", "Oncology"),
    ("migraine", "calcitonin receptor", "headache frequency", "Neurology"),
)
_JOURNALS = (
    "New England Journal of Medicine",
    "Lancet",
    "JAMA",
    "BMJ",
)
_DEFAULT_QUERIES: tuple[tuple[str, str, str, dict[str, Any]], ...] = (
    ("and_en", "insulin diabetes", "and", {}),
    ("or_en", "insulin amlodipine", "or", {}),
    ("narrow_en", "blood pressure hypertension", "narrow", {}),
    ("filtered_year", "diabetes", "and", {"year_from": 2024, "year_to": 2026}),
    ("filtered_lang", "diabetes", "and", {"language": "eng"}),
    ("arabic", "الانسولين فعاليه", "and", {}),
)


def _percentile(samples: list[float], pct: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    rank = (len(ordered) - 1) * pct
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return round(ordered[low], 3)
    weight = rank - low
    return round(ordered[low] * (1.0 - weight) + ordered[high] * weight, 3)


def _build_corpus_xml(path: Path, doc_count: int) -> None:
    parts = ['<?xml version="1.0" encoding="utf-8"?><PubmedArticleSet>']
    for idx in range(1, doc_count + 1):
        topic, drug, endpoint, specialty = _TOPICS[(idx - 1) % len(_TOPICS)]
        journal = _JOURNALS[(idx - 1) % len(_JOURNALS)]
        year = 2018 + (idx % 9)
        if idx % 20 == 0:
            title = f"العلاج الدوائي لمرض السكري دراسة {idx}"
            abstract = (
                f"تقييم فعالية الأنسولين في علاج {topic} باستخدام {drug}."
            )
            lang = "ara"
        else:
            title = f"Randomized trial of {drug} for {topic} ({specialty} #{idx})"
            abstract = (
                f'<AbstractText Label="METHODS">Multicenter cohort {idx} evaluating '
                f"{drug} in patients with {topic}.</AbstractText>"
                f'<AbstractText Label="RESULTS">Improved {endpoint} over 12 months.</AbstractText>'
            )
            lang = "eng"
        if idx % 20 == 0:
            abstract_xml = f"<AbstractText>{abstract}</AbstractText>"
        else:
            abstract_xml = abstract
        parts.append(
            "<PubmedArticle><MedlineCitation>"
            f"<PMID>{idx}</PMID>"
            "<Article>"
            f"<Journal><Title>{journal}</Title>"
            f"<JournalIssue><PubDate><Year>{year}</Year></PubDate></JournalIssue></Journal>"
            f"<ArticleTitle>{title}</ArticleTitle>"
            f"<Abstract>{abstract_xml}</Abstract>"
            f"<Language>{lang}</Language>"
            "<AuthorList><Author><LastName>Smith</LastName>"
            f"<ForeName>A{idx % 17}</ForeName></Author></AuthorList>"
            "<PublicationTypeList>"
            "<PublicationType>Randomized Controlled Trial</PublicationType>"
            "</PublicationTypeList>"
            "</Article>"
            "<MeshHeadingList><MeshHeading>"
            f"<DescriptorName>{specialty}</DescriptorName>"
            "</MeshHeading></MeshHeadingList>"
            "</MedlineCitation></PubmedArticle>"
        )
    parts.append("</PubmedArticleSet>")
    with gzip.open(path, "wb") as handle:
        handle.write("".join(parts).encode("utf-8"))


def run_benchmark(
    *,
    doc_count: int = 1000,
    query_iterations: int = 20,
    limit: int = 20,
) -> dict[str, Any]:
    """Run a self-contained deterministic SPARK benchmark in a temp directory."""
    if not 10 <= doc_count <= 200_000:
        raise ValueError("doc_count must be between 10 and 200000")
    if not 1 <= query_iterations <= 500:
        raise ValueError("query_iterations must be between 1 and 500")
    if not 1 <= limit <= 1000:
        raise ValueError("limit must be between 1 and 1000")

    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        xml_path = root / "pubmed27n0001.xml.gz"
        _build_corpus_xml(xml_path, doc_count)
        store = snapshot_manager.SnapshotStore(root / "snaps")

        t0 = time.perf_counter()
        result = update_coordinator.run_ingestion(
            store, [xml_path], verify_md5=False
        )
        ingest_ms = (time.perf_counter() - t0) * 1000.0
        db_path = store.active_path()
        if db_path is None:
            raise RuntimeError("benchmark ingestion produced no active snapshot")

        db_bytes = db_path.stat().st_size
        with closing(sqlite3.connect(read_only_uri(db_path), uri=True)) as conn:
            ar_rows = conn.execute("SELECT COUNT(*) FROM docs_fts_ar").fetchone()[0]
            meta_rows = conn.execute("SELECT COUNT(*) FROM docs_meta").fetchone()[0]

        t1 = time.perf_counter()
        gate = integrity.validate_snapshot(db_path)
        gate_ms = (time.perf_counter() - t1) * 1000.0

        query_stats: dict[str, dict[str, Any]] = {}
        for label, query_text, mode, filters in _DEFAULT_QUERIES:
            samples: list[float] = []
            hit_count = 0
            # Warmup once per query profile
            hits = retrieval.search(
                db_path, query_text, limit, match_mode=mode, **filters
            )
            hit_count = len(hits)
            for _ in range(query_iterations):
                qs = time.perf_counter()
                retrieval.search(
                    db_path, query_text, limit, match_mode=mode, **filters
                )
                samples.append((time.perf_counter() - qs) * 1000.0)
            query_stats[label] = {
                "hits": hit_count,
                "min_ms": round(min(samples), 3),
                "p50_ms": _percentile(samples, 0.50),
                "p95_ms": _percentile(samples, 0.95),
                "p99_ms": _percentile(samples, 0.99),
                "max_ms": round(max(samples), 3),
            }

        return {
            "ok": gate.ok and result.promoted,
            "environment": {
                "spark_version": __version__,
                "python_version": platform.python_version(),
                "sqlite_version": sqlite3.sqlite_version,
                "expat_version": expat.EXPAT_VERSION,
            },
            "corpus": {
                "doc_count": doc_count,
                "xml_gz_bytes": xml_path.stat().st_size,
                "db_bytes": db_bytes,
                "bytes_per_doc": round(db_bytes / doc_count, 1),
                "docs_meta_rows": meta_rows,
                "docs_fts_ar_rows": ar_rows,
            },
            "ingest": {
                "total_ms": round(ingest_ms, 2),
                "docs_per_sec": round(doc_count / max(ingest_ms / 1000.0, 1e-6), 1),
                "ms_per_doc": round(ingest_ms / doc_count, 3),
            },
            "integrity_gate": {
                "ok": gate.ok,
                "total_ms": round(gate_ms, 2),
            },
            "queries": query_stats,
        }

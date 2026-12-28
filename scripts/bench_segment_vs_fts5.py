"""Comparative evaluation: reference engine (FTS5) vs segment mmap index.

Corpus: the real full-judged pool ingested through spark.ingest (46,336
records = every PMID judged 0/1/2 for the TREC CDS topics in the committed
fetched-restricted qrels; the same pool as the repo's e0-fulljudged run).

Query sets (all run identically through BOTH engines):
  A. frozen E0-v1 sample queries (docs/e0/queries.csv; duplicate-QID checked
     before dict conversion), OR mode - correctness + latency set;
  B. common-term stress queries (dense postings, heavy Top-K path), OR mode;
  C. strict-AND subset (frozen baseline mode);
  D. TREC CDS 2015 (30 topics) + 2016 (first 20 short-summary topics)
     summaries - the queries whose judged pool IS this corpus, so qrels-based
     MRR/Recall are meaningful here. Topic selection follows the repo's
     documented e0_common rules.

Nothing is tuned against judgments; quality numbers are reported for BOTH
engines to demonstrate end-to-end equality, never superiority.
"""
from __future__ import annotations

import csv
import json
import math
import resource
import statistics
import sqlite3
import sys
import time
from contextlib import closing
from pathlib import Path

REPO = Path("/home/z/my-project/spark-pubmed")
sys.path.insert(0, str(REPO / "src"))

from spark import eval_harness  # noqa: E402
from spark.retrieval import search as fts5_search  # noqa: E402
from spark.segment_index import (  # noqa: E402
    SegmentIndex,
    check_qids_match,
    qids_to_map,
)

DATABASE = Path("/home/z/my-project/e0-build/store-judged/spark.sqlite3")
INDEX = Path("/home/z/my-project/e0-build/segment-index")
QUERIES_CSV = REPO / "docs/e0/queries.csv"
ARTIFACTS = REPO / "docs/e0/results/e0-fulljudged-2026-12-26"
TOPICS_2015 = Path("/home/z/my-project/e0-build/topics/topics-2015.xml")
TOPICS_2016 = Path("/home/z/my-project/e0-build/topics/topics-2016.xml")
LIMIT = 100
MAX_QUERY_TOKENS = 64

STRESS_QUERIES = [
    "patients", "study treatment results", "risk factors analysis",
    "cancer cells expression", "clinical data patients group",
    "disease blood high levels",
]
AND_QUERIES = [
    "corticosteroids mortality pneumonia", "insulin resistance glucose",
    "antibiotic resistance genes", "stem cells transplantation",
    "gene expression profiling",
]


def peak_rss_mb() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def load_queries() -> list[dict[str, str]]:
    with QUERIES_CSV.open(newline="", encoding="utf-8") as stream:
        rows = [dict(row) for row in csv.DictReader(stream)]
    # duplicate-QID check happens BEFORE the dict conversion (fail closed)
    return list(qids_to_map(rows, key="query_id").values())


def load_trec_topics() -> tuple[list[dict[str, str]], dict[str, dict[str, dict[str, int]]]]:
    """CDS 2015 topics 1-30 + first 20 short-summary 2016 topics (e0_common rules)."""
    all_2015 = eval_harness.load_cds_topics(TOPICS_2015)
    selected_2015 = [t for t in all_2015 if len(t.get("summary", "").split()) <= MAX_QUERY_TOKENS]
    selected_2016: list[dict[str, str]] = []
    for topic in eval_harness.load_cds_topics(TOPICS_2016):
        if len(selected_2016) >= 20:
            break
        if len(topic.get("summary", "").split()) <= MAX_QUERY_TOKENS:
            selected_2016.append(topic)
    qrels = load_qrels()
    check_qids_match(
        [f"cds2015:{t['number']}" for t in selected_2015]
        + [f"cds2016:{t['number']}" for t in selected_2016],
        [f"{year}:{number}" for year, topics in qrels.items() for number in topics],
    )
    return [
        {"qid": t["number"], "text": t["summary"], "set": "cds2015"}
        for t in selected_2015
    ] + [
        {"qid": t["number"], "text": t["summary"], "set": "cds2016"}
        for t in selected_2016
    ], qrels


def load_qrels() -> dict[str, dict[str, dict[str, int]]]:
    """{set_name: {topic_number: {pmid: grade}}} - years share topic numbers."""
    qrels: dict[str, dict[str, dict[str, int]]] = {}
    for set_name, name in (
        ("cds2015", "qrels-cds2015-fulljudged.txt"),
        ("cds2016", "qrels-cds2016-fulljudged.txt"),
    ):
        for line in (ARTIFACTS / name).read_text().splitlines():
            parts = line.split()
            if len(parts) == 4:
                qrels.setdefault(set_name, {}).setdefault(parts[0], {})[parts[2]] = int(parts[3])
    return qrels


def normalize_query(text: str) -> str:
    """Token-normalize exactly like the repo's official bench_fts5.py gate.

    Each whitespace token of a frozen query may itself tokenize to several
    unicode61 tokens (e.g. 'post-ACS'), which the reference engine treats as a
    multi-token PHRASE. The segment engine fails closed on phrases (documented
    limitation), so both engines receive the same token-normalized string:
    unicode61 tokens, deduplicated, capped at 64. Identical treatment for both
    engines.
    """
    from spark.segment_index import tokenize

    seen: list[str] = []
    for token in tokenize(text):
        if token not in seen:
            seen.append(token)
    return " ".join(seen[:64])


def mrr_at_k(ranking: list[str], relevant: set[str], k: int = 10) -> float:
    for position, docid in enumerate(ranking[:k], start=1):
        if docid in relevant:
            return 1.0 / position
    return 0.0


def recall_at_k(ranking: list[str], relevant: set[str], k: int) -> float:
    if not relevant:
        return 0.0
    hits = sum(1 for docid in ranking[:k] if docid in relevant)
    return hits / len(relevant)


def compare_pair(text: str, mode: str, relevant: set[str], qid: str) -> dict:
    started = time.perf_counter()
    ref_rows = fts5_search(DATABASE, text, limit=LIMIT, match_mode=mode)
    ref_elapsed = time.perf_counter() - started
    started = time.perf_counter()
    seg_rows = index.search(text, limit=LIMIT, match_mode=mode)
    seg_elapsed = time.perf_counter() - started
    stats = index.last_stats.as_dict()
    ref_ranking = [str(row["pmid"]) for row in ref_rows]
    seg_ranking = [str(row["pmid"]) for row in seg_rows]
    both_empty = not ref_ranking and not seg_ranking
    return {
        "qid": qid,
        "mode": mode,
        "ref_count": len(ref_ranking),
        "seg_count": len(seg_ranking),
        "scores_bit_equal": len(ref_rows) == len(seg_rows)
        and all(
            float(r["score"]) == float(s["score"]) for r, s in zip(ref_rows, seg_rows)
        ),
        "top1_equal": (ref_ranking[:1] == seg_ranking[:1]) if not both_empty else True,
        "candidates_equal": set(ref_ranking) == set(seg_ranking),
        "ranks_matched": sum(1 for a, b in zip(ref_ranking, seg_ranking) if a == b),
        "ref_mrr10": mrr_at_k(ref_ranking, relevant),
        "seg_mrr10": mrr_at_k(seg_ranking, relevant),
        "ref_recall1": recall_at_k(ref_ranking, relevant, 1),
        "seg_recall1": recall_at_k(seg_ranking, relevant, 1),
        "ref_recall10": recall_at_k(ref_ranking, relevant, 10),
        "seg_recall10": recall_at_k(seg_ranking, relevant, 10),
        "ref_ms": ref_elapsed * 1000,
        "seg_ms": seg_elapsed * 1000,
        "stats": stats,
    }


def summarize(subset: list[dict], label: str) -> dict:
    n = len(subset)
    seg_ms = [r["seg_ms"] for r in subset]
    ref_ms = [r["ref_ms"] for r in subset]
    seg_sorted = sorted(seg_ms)
    p95 = seg_sorted[max(0, math.ceil(0.95 * len(seg_sorted)) - 1)]
    return {
        "label": label,
        "n": n,
        "bit_exact_scores": sum(1 for r in subset if r["scores_bit_equal"]),
        "top1_equal": sum(1 for r in subset if r["top1_equal"]),
        "candidates_equal": sum(1 for r in subset if r["candidates_equal"]),
        "rank_positions_matched": sum(r["ranks_matched"] for r in subset),
        "total_positions": sum(r["ref_count"] for r in subset),
        "mrr10": {"ref": statistics.fmean(r["ref_mrr10"] for r in subset),
                  "seg": statistics.fmean(r["seg_mrr10"] for r in subset)},
        "recall1": {"ref": statistics.fmean(r["ref_recall1"] for r in subset),
                    "seg": statistics.fmean(r["seg_recall1"] for r in subset)},
        "recall10": {"ref": statistics.fmean(r["ref_recall10"] for r in subset),
                     "seg": statistics.fmean(r["seg_recall10"] for r in subset)},
        "latency_ms": {
            "ref_p50": statistics.median(ref_ms),
            "ref_mean": statistics.fmean(ref_ms),
            "ref_max": max(ref_ms),
            "seg_p50": statistics.median(seg_ms),
            "seg_mean": statistics.fmean(seg_ms),
            "seg_p95": p95,
            "seg_max": max(seg_ms),
        },
    }


index: SegmentIndex


def main() -> int:
    global index
    e0_queries = load_queries()
    trec_queries, qrels = load_trec_topics()
    print(f"e0 queries: {len(e0_queries)}; trec topics: {len(trec_queries)}; "
          f"qrels topics: {sum(len(v) for v in qrels.values())}")

    started = time.perf_counter()
    index = SegmentIndex.load(INDEX, verify_checksums=True)
    load_seconds = time.perf_counter() - started
    print(f"segment index load (with sha256 verification): {load_seconds*1000:.0f} ms; "
          f"peak RSS so far {peak_rss_mb():.0f} MB")

    records: list[dict] = []
    for query_row in e0_queries:
        records.append(compare_pair(
            normalize_query(query_row["query_text"]), "or",
            set(), f"e0:{query_row['query_id']}"))
    for text in STRESS_QUERIES:
        records.append(compare_pair(text, "or", set(), f"stress:{text[:20]}"))
    for text in AND_QUERIES:
        records.append(compare_pair(text, "and", set(), f"and:{text[:20]}"))
    for topic in trec_queries:
        relevant = {
            pmid for pmid, g in qrels.get(topic["set"], {}).get(topic["qid"], {}).items()
            if g >= 1
        }
        records.append(compare_pair(
            normalize_query(topic["text"]), "or", relevant,
            f"{topic['set']}:{topic['qid']}"))

    subsets = [
        summarize([r for r in records if r["qid"].startswith("e0:")], "E0 frozen queries (OR)"),
        summarize([r for r in records if r["qid"].startswith("stress:")], "stress queries (OR)"),
        summarize([r for r in records if r["qid"].startswith("and:")], "strict-AND subset"),
        summarize([r for r in records if r["qid"].startswith("cds2015:")], "TREC CDS 2015 (30 topics, OR)"),
        summarize([r for r in records if r["qid"].startswith("cds2016:")], "TREC CDS 2016 (20 topics, OR)"),
    ]
    counters = {
        key: sum(r["stats"][key] for r in records)
        for key in ("segments_evaluated", "segments_with_results", "matched_terms",
                    "posting_lists_scanned", "candidates")
    }

    print("\n=== correctness vs reference ===")
    for summary in subsets:
        print(f"[{summary['label']}] n={summary['n']}")
        print(f"  bit-exact score sequences: {summary['bit_exact_scores']}/{summary['n']}")
        print(f"  exact top-1 match:         {summary['top1_equal']}/{summary['n']}")
        print(f"  exact candidate sets:      {summary['candidates_equal']}/{summary['n']}")
        print(f"  exact rank agreement:      {summary['rank_positions_matched']}/{summary['total_positions']}")
        if summary["label"].startswith("TREC"):
            print(f"  MRR@10    ref={summary['mrr10']['ref']:.6f} seg={summary['mrr10']['seg']:.6f}")
            print(f"  Recall@1  ref={summary['recall1']['ref']:.6f} seg={summary['recall1']['seg']:.6f}")
            print(f"  Recall@10 ref={summary['recall10']['ref']:.6f} seg={summary['recall10']['seg']:.6f}")
        lat = summary["latency_ms"]
        print(f"  latency ms ref p50={lat['ref_p50']:.1f} mean={lat['ref_mean']:.1f} max={lat['ref_max']:.1f} | "
              f"seg p50={lat['seg_p50']:.1f} mean={lat['seg_mean']:.1f} p95={lat['seg_p95']:.1f} max={lat['seg_max']:.1f}")
    print(f"\ncounters over all {len(records)} queries: {counters}")
    print(f"peak RSS: {peak_rss_mb():.0f} MB")
    index_bytes = index.index_bytes()
    db_bytes = DATABASE.stat().st_size
    print(f"index size: segment={index_bytes/1e6:.1f} MB vs sqlite db={db_bytes/1e6:.1f} MB")

    # --- exact rank proofs for TREC relevant anchors ----------------------
    proofs = []
    with closing(sqlite3.connect(f"file:{DATABASE}?mode=ro", uri=True)) as con:
        corpus_pmids = {row[0] for row in con.execute("SELECT pmid FROM docs")}
    proof_topics = [t for t in trec_queries if t["set"] == "cds2015"][:12]
    for topic in proof_topics:
        relevant = {
            pmid for pmid, g in qrels.get(topic["set"], {}).get(topic["qid"], {}).items()
            if g >= 1 and pmid in corpus_pmids
        }
        if not relevant:
            continue
        text = normalize_query(topic["text"])
        full = fts5_search(DATABASE, text, limit=1000, match_mode="or")
        ranked_relevant = [
            (position, str(row["pmid"]))
            for position, row in enumerate(full, start=1)
            if str(row["pmid"]) in relevant
        ]
        if not ranked_relevant:
            continue
        ref_rank, pmid = ranked_relevant[0]
        seg_rank = index.exact_rank_full(text, pmid, match_mode="or")
        proofs.append({"qid": topic["qid"], "pmid": pmid, "seg_rank": seg_rank,
                       "ref_rank": ref_rank, "match": seg_rank == ref_rank})
    print("\n=== exact-rank proofs (TREC relevant anchors, full ranking) ===")
    for proof in proofs:
        print(f"  topic={proof['qid']} pmid={proof['pmid']}: segment rank={proof['seg_rank']} "
              f"reference rank={proof['ref_rank']} match={proof['match']}")

    # --- hybrid architecture measurement ----------------------------------
    # SQLite owns candidate generation + bibliographic filters (year), the
    # segment engine re-scores the surviving candidates with exact BM25.
    print("\n=== hybrid path (FTS5 candidates + segment re-scoring) ===")
    hybrid_records = []
    for topic in [t for t in trec_queries if t["set"] == "cds2015"]:
        text = normalize_query(topic["text"])
        started = time.perf_counter()
        filtered = fts5_search(DATABASE, text, limit=1000, match_mode="or", year_from=1985)
        candidates_ms = (time.perf_counter() - started) * 1000
        started = time.perf_counter()
        hybrid = index.score_candidates(
            text, [int(row["pmid"]) for row in filtered], match_mode="or", limit=100
        )
        rescore_ms = (time.perf_counter() - started) * 1000
        pure_filtered = fts5_search(DATABASE, text, limit=100, match_mode="or", year_from=1985)
        equal = [str(r["pmid"]) for r in pure_filtered] == [str(r["pmid"]) for r in hybrid]
        scores_equal = [float(r["score"]) for r in pure_filtered] == [
            float(r["score"]) for r in hybrid
        ]
        hybrid_records.append({
            "qid": topic["qid"],
            "candidates": len(filtered),
            "candidates_ms": candidates_ms,
            "rescore_ms": rescore_ms,
            "total_ms": candidates_ms + rescore_ms,
            "ranking_equal": equal,
            "scores_equal": scores_equal,
        })
    hybrid_total = [r["total_ms"] for r in hybrid_records]
    pure_filtered_ms = []
    for topic in [t for t in trec_queries if t["set"] == "cds2015"]:
        text = normalize_query(topic["text"])
        started = time.perf_counter()
        fts5_search(DATABASE, text, limit=100, match_mode="or", year_from=1985)
        pure_filtered_ms.append((time.perf_counter() - started) * 1000)
    print(f"hybrid: candidate-gen(FTS5, limit 1000, year>=1985) + segment re-score")
    print(f"  ranking equal to pure filtered FTS5: "
          f"{sum(1 for r in hybrid_records if r['ranking_equal'])}/{len(hybrid_records)}; "
          f"scores bit-equal: {sum(1 for r in hybrid_records if r['scores_equal'])}/{len(hybrid_records)}")
    print(f"  hybrid total ms: p50={statistics.median(hybrid_total):.1f} "
          f"mean={statistics.fmean(hybrid_total):.1f}")
    print(f"  pure FTS5 filtered ms: p50={statistics.median(pure_filtered_ms):.1f} "
          f"mean={statistics.fmean(pure_filtered_ms):.1f}")
    print(f"  candidates per query (mean): "
          f"{statistics.fmean(r['candidates'] for r in hybrid_records):.0f}")

    Path("/home/z/my-project/e0-build/compare-results.json").write_text(json.dumps({
        "load_seconds": load_seconds,
        "summaries": subsets,
        "counters": counters,
        "index_bytes": index_bytes,
        "db_bytes": db_bytes,
        "peak_rss_mb": peak_rss_mb(),
        "proofs": proofs,
        "hybrid": {
            "records": hybrid_records,
            "hybrid_p50_ms": statistics.median(hybrid_total),
            "hybrid_mean_ms": statistics.fmean(hybrid_total),
            "pure_filtered_p50_ms": statistics.median(pure_filtered_ms),
            "pure_filtered_mean_ms": statistics.fmean(pure_filtered_ms),
        },
        "records": [{k: v for k, v in r.items() if k != "stats"} | {"stats": r["stats"]} for r in records],
    }, indent=2))
    print("\nwrote /home/z/my-project/e0-build/compare-results.json")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

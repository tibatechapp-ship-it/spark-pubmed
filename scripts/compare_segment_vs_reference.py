"""Development-only comparison: reference FTS5 engine vs grouped mmap segment index.

Runs BOTH engines on the SAME corpus and the SAME frozen E0 development queries
and reports exact ranking parity plus quality/latency/memory/size metrics.  Full
candidate ranges are swept until exhaustion on BOTH engines (no fixed window);
queries whose complete ranges differ in length are declared as range mismatches
instead of being silently compared truncated.  This script never touches held-out
data; it is a development harness, not part of the runtime package.  Per-engine
peak RSS is isolated by running each engine in its own subprocess
(``--engine reference|segment``) and merging the JSON results.

Usage:
    python scripts/compare_segment_vs_reference.py \
        --database pilot.sqlite --index pilot_segment \
        --queries docs/e0/queries.csv --judgments docs/e0/judgments.csv \
        --baseline docs/e0/runs/2026-12-27-pilot-slice/rankings.json \
        --modes and,or --limit 100 --out report.json
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import resource
import sqlite3
import statistics
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark.config import load_settings  # noqa: E402
from spark.evaluation import evaluate_run  # noqa: E402
from spark.retrieval import search as ref_search  # noqa: E402
from spark.segment_index import SegmentIndex  # noqa: E402


def load_queries_csv(path: str | Path) -> list[tuple[str, str]]:
    """Load (query_id, text) pairs; fail closed on duplicate QIDs before any dict."""
    rows: list[tuple[str, str]] = []
    seen: set[str] = set()
    with open(path, newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            qid = (row.get("query_id") or "").strip()
            if not qid:
                raise ValueError("empty query_id in queries CSV")
            if qid in seen:
                raise ValueError(f"duplicate query_id: {qid}")
            seen.add(qid)
            rows.append((qid, row["query_text"]))
    if not rows:
        raise ValueError("queries CSV is empty")
    return rows


def _no_duplicate_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate baseline key: {key}")
        result[key] = value
    return result


def load_baseline_json(path: str | Path) -> dict[str, list[str]]:
    """Load frozen baseline rankings; detect duplicate JSON keys before dict cast."""
    with open(path, encoding="utf-8") as handle:
        data = json.load(handle, object_pairs_hook=_no_duplicate_pairs)
    if not isinstance(data, dict):
        raise ValueError("baseline rankings must be a JSON object")
    for qid, ranked in data.items():
        if not isinstance(ranked, list) or any(not isinstance(p, str) for p in ranked):
            raise ValueError(f"baseline ranking for {qid} must be a list of PMID strings")
    return data


def check_qid_alignment(qids, baseline_keys) -> None:
    query_set, baseline_set = set(qids), set(baseline_keys)
    if query_set != baseline_set:
        raise ValueError(
            "QID set mismatch between queries and baseline: "
            f"missing={sorted(query_set - baseline_set)} extra={sorted(baseline_set - query_set)}")


def load_judgments_csv(path: str | Path) -> dict[str, dict[str, str]]:
    """Load judgments; reject duplicate (query_id, pmid) rows fail-closed.

    Duplicate rows previously overwrote each other silently, dropping one
    adjudication without a trace.  A duplicated pair means the judgment file
    is inconsistent, so loading fails with an explicit error instead.
    """
    judgments: dict[str, dict[str, str]] = {}
    seen: set[tuple[str, str]] = set()
    with open(path, newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            qid = (row.get("query_id") or "").strip()
            pmid = (row.get("pmid") or "").strip()
            if not qid or not pmid:
                raise ValueError(
                    f"judgment row missing query_id or pmid: {dict(row)!r}")
            label = (row.get("adjudication_label") or row.get("initial_label") or "").strip()
            if label not in {"R", "N", "U"}:
                raise ValueError(f"invalid judgment label for {qid}/{pmid}: {label!r}")
            if (qid, pmid) in seen:
                raise ValueError(
                    f"duplicate judgment for query_id={qid!r} pmid={pmid!r}: "
                    "rejecting the file instead of silently dropping a label")
            seen.add((qid, pmid))
            judgments.setdefault(qid, {})[pmid] = label
    return judgments


def _metrics(rankings, judgments) -> dict[str, float]:
    mrr10 = evaluate_run(rankings, judgments, mrr_cutoff=10, recall_cutoff=10, ndcg_cutoff=10)
    r1 = evaluate_run(rankings, judgments, mrr_cutoff=10, recall_cutoff=1, ndcg_cutoff=10)
    return {"mrr_at_10": mrr10["mrr"], "recall_at_10": mrr10["macro_recall"],
            "recall_at_1": r1["macro_recall"], "ndcg_at_10": mrr10["ndcg"],
            "zero_result_queries": mrr10["zero_result_count"]}


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1)))))
    return ordered[index]


def _reference_full_rows(database, text, mode) -> list[dict[str, object]]:
    """Sweep the reference engine until exhaustion; no fixed result window.

    Pages through :func:`spark.retrieval.search` with ``offset`` pagination
    under its deterministic ``ORDER BY score, d.pmid`` ordering until a short
    page marks exhaustion, so the compared range is complete regardless of the
    candidate count.  The page size honours ``SPARK_MAX_SEARCH_LIMIT``
    (default 1000); raising it sweeps the same complete range in fewer pages.
    """
    page_size = load_settings().max_search_limit
    rows: list[dict[str, object]] = []
    offset = 0
    while True:
        page = ref_search(database, text, limit=page_size, match_mode=mode, offset=offset)
        rows.extend(page)
        if len(page) < page_size:
            return rows
        offset += page_size


def run_reference(database, queries, modes, limit) -> dict:
    load_start = time.perf_counter()
    con = sqlite3.connect(f"file:{Path(database).resolve()}?mode=ro", uri=True)
    con.execute("SELECT count(*) FROM docs_fts").fetchone()
    load_seconds = time.perf_counter() - load_start
    con.close()
    rankings: dict[str, dict[str, list]] = {m: {} for m in modes}
    latencies: dict[str, list[float]] = {m: [] for m in modes}
    full: dict[str, dict[str, list]] = {m: {} for m in modes}
    for mode in modes:
        for qid, text in queries:
            start = time.perf_counter()
            rows = ref_search(database, text, limit=limit, match_mode=mode)
            latencies[mode].append(time.perf_counter() - start)
            rankings[mode][qid] = [r["pmid"] for r in rows]
            full[mode][qid] = [(r["pmid"], r["score"])
                               for r in _reference_full_rows(database, text, mode)]
    return {"engine": "reference_fts5", "load_seconds": load_seconds,
            "latencies": latencies, "rankings": rankings, "full": full,
            "peak_rss_kb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "index_bytes": Path(database).stat().st_size,
            "sqlite_version": sqlite3.sqlite_version}


def run_segment(index_dir, queries, modes, limit) -> dict:
    load_start = time.perf_counter()
    index = SegmentIndex(index_dir, verify_hashes=True)
    load_seconds = time.perf_counter() - load_start
    rankings: dict[str, dict[str, list]] = {m: {} for m in modes}
    latencies: dict[str, list[float]] = {m: [] for m in modes}
    full: dict[str, dict[str, list]] = {m: {} for m in modes}
    counters = {"segments_evaluated": 0, "segments_with_hits": 0, "postings_scanned": 0,
                "positions_examined": 0, "matched_phrase_slots": 0, "candidate_docs": 0}
    rank_proofs = []
    for mode in modes:
        for qid, text in queries:
            start = time.perf_counter()
            rows, stats = index.search_with_stats(text, limit, match_mode=mode)
            latencies[mode].append(time.perf_counter() - start)
            rankings[mode][qid] = [r["pmid"] for r in rows]
            for key in counters:
                counters[key] += getattr(stats, key)
            _p, _d, _i, scored, _s = index._evaluate(text, mode)
            full[mode][qid] = [(pmid, score) for score, pmid, _doc in scored]
    index.close()
    size = sum(p.stat().st_size for p in Path(index_dir).rglob("*") if p.is_file())
    return {"engine": "segment_mmap", "load_seconds": load_seconds,
            "latencies": latencies, "rankings": rankings, "full": full,
            "counters": counters, "rank_proofs": rank_proofs,
            "peak_rss_kb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            "index_bytes": size, "sqlite_version": sqlite3.sqlite_version}


def _parity_report(ref: dict, seg: dict, queries, judgments, modes, limit) -> dict:
    """Build the parity report with the three metric groups separated.

    ``candidates`` measures set agreement over the COMPLETE (exhausted)
    ranges; ``ordering`` measures ID-sequence agreement (requested top-K
    window and full range); ``scores`` measures BM25 agreement for documents
    present in both ranges.  Keeping the groups apart means a regression in
    one of them can no longer hide behind a conflated pass/fail counter.
    """
    qids = [qid for qid, _ in queries]
    report = {"modes": {}}
    for mode in modes:
        exact_set = exact_rank = exact_top1 = full_order = exact_full_score = 0
        range_mismatch = 0
        jaccards: list[float] = []
        score_deltas: list[float] = []
        reference_full_docs = segment_full_docs = 0
        for qid in qids:
            r_list = ref["rankings"][mode][qid]
            s_list = seg["rankings"][mode][qid]
            if r_list == s_list:
                exact_rank += 1
            if r_list[:1] == s_list[:1]:
                exact_top1 += 1
            r_full = ref["full"][mode][qid]
            s_full = seg["full"][mode][qid]
            reference_full_docs += len(r_full)
            segment_full_docs += len(s_full)
            r_set = {pmid for pmid, _score in r_full}
            s_set = {pmid for pmid, _score in s_full}
            union = r_set | s_set
            jaccards.append(len(r_set & s_set) / len(union) if union else 1.0)
            if len(r_full) != len(s_full):
                range_mismatch += 1
            if [pmid for pmid, _score in r_full] == [pmid for pmid, _score in s_full]:
                full_order += 1
            if r_set == s_set:
                exact_set += 1
            if r_full == s_full:
                exact_full_score += 1
            r_scores = dict(r_full)
            s_scores = dict(s_full)
            for pmid in r_set & s_set:
                score_deltas.append(abs(r_scores[pmid] - s_scores[pmid]))
        n = len(qids)
        ref_metrics = _metrics(ref["rankings"][mode], judgments)
        seg_metrics = _metrics(seg["rankings"][mode], judgments)
        rl, sl = ref["latencies"][mode], seg["latencies"][mode]
        report["modes"][mode] = {
            "queries": n,
            "candidates": {
                "exact_set_match": exact_set / n,
                "mean_jaccard": statistics.mean(jaccards) if jaccards else 1.0,
                "range_mismatch_queries": range_mismatch,
                "reference_full_docs": reference_full_docs,
                "segment_full_docs": segment_full_docs,
            },
            "ordering": {
                "exact_rank_match": exact_rank / n,
                "exact_top1_match": exact_top1 / n,
                "full_order_match": full_order / n,
            },
            "scores": {
                "exact_full_score_match": exact_full_score / n,
                "max_abs_score_delta": max(score_deltas) if score_deltas else 0.0,
                "mean_abs_score_delta": (statistics.mean(score_deltas)
                                         if score_deltas else 0.0),
                "compared_doc_pairs": len(score_deltas),
            },
            "reference_metrics": ref_metrics,
            "segment_metrics": seg_metrics,
            "reference_query_ms_mean": 1000 * statistics.mean(rl),
            "reference_query_ms_p95": 1000 * _p95(rl),
            "segment_query_ms_mean": 1000 * statistics.mean(sl),
            "segment_query_ms_p95": 1000 * _p95(sl),
        }
    report["reference_load_seconds"] = ref["load_seconds"]
    report["segment_load_seconds"] = seg["load_seconds"]
    report["reference_peak_rss_kb"] = ref["peak_rss_kb"]
    report["segment_peak_rss_kb"] = seg["peak_rss_kb"]
    report["reference_index_bytes"] = ref["index_bytes"]
    report["segment_index_bytes"] = seg["index_bytes"]
    report["segment_counters"] = seg["counters"]
    return report


def _engine_worker(args) -> dict:
    queries = load_queries_csv(args.queries)
    if args.engine == "reference":
        return run_reference(args.database, queries, args.modes.split(","), args.limit)
    return run_segment(args.index, queries, args.modes.split(","), args.limit)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True)
    parser.add_argument("--index", required=True)
    parser.add_argument("--queries", required=True)
    parser.add_argument("--judgments", required=True)
    parser.add_argument("--baseline", default=None)
    parser.add_argument("--modes", default="and,or")
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--out", default=None)
    parser.add_argument("--engine", choices=["reference", "segment", "both"], default="both")
    parser.add_argument("--json-out", default=None, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)

    if args.engine in ("reference", "segment"):
        result = _engine_worker(args)
        text = json.dumps(result)
        if args.json_out:
            Path(args.json_out).write_text(text, encoding="utf-8")
        else:
            print(text)
        return 0

    queries = load_queries_csv(args.queries)
    qids = [qid for qid, _ in queries]
    judgments = load_judgments_csv(args.judgments)
    if set(judgments) != set(qids):
        raise ValueError("judgments QID set differs from queries QID set")
    baseline = None
    if args.baseline:
        baseline = load_baseline_json(args.baseline)
        check_qid_alignment(qids, baseline.keys())

    import tempfile
    results = {}
    for engine in ("reference", "segment"):
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as handle:
            out_path = handle.name
        cmd = [sys.executable, str(Path(__file__).resolve()), "--engine", engine,
               "--database", args.database, "--index", args.index, "--queries", args.queries,
               "--judgments", args.judgments, "--modes", args.modes, "--limit", str(args.limit),
               "--json-out", out_path]
        subprocess.run(cmd, check=True)
        results[engine] = json.loads(Path(out_path).read_text(encoding="utf-8"))
        os.unlink(out_path)

    report = _parity_report(results["reference"], results["segment"], queries, judgments,
                            args.modes.split(","), args.limit)
    report["environment"] = {"python": platform.python_version(),
                             "platform": platform.platform(),
                             "sqlite": sqlite3.sqlite_version}
    report["inputs"] = {"queries": args.queries, "judgments": args.judgments,
                        "database": args.database, "index": args.index,
                        "baseline": args.baseline, "limit": args.limit}
    if baseline is not None:
        frozen_match = {}
        for mode in report["modes"]:
            same = sum(1 for qid in qids
                       if results["reference"]["rankings"][mode][qid] == baseline.get(qid, []))
            frozen_match[mode] = same / len(qids)
        report["live_reference_vs_frozen_baseline_match"] = frozen_match
    text = json.dumps(report, indent=1, sort_keys=True)
    if args.out:
        Path(args.out).write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

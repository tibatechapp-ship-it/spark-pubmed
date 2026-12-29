"""Development-only comparison: reference FTS5 engine vs grouped mmap segment index.

Runs BOTH engines on the SAME corpus and the SAME frozen E0 development queries
and reports exact ranking parity plus quality/latency/memory/size metrics.  This
script never touches held-out data; it is a development harness, not part of the
runtime package.  Per-engine peak RSS is isolated by running each engine in its
own subprocess (``--engine reference|segment``) and merging the JSON results.

Full-result parity runs WITHOUT any hidden truncation cap (no ``LIMIT 1000``),
and separates candidate-set parity, rank-order parity, exact score parity, and
within-tolerance (1e-9) score parity. Duplicate or conflicting judgment rows
fail closed instead of silently overwriting prior labels.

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
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark.evaluation import evaluate_run  # noqa: E402
from spark.ingest import contains_arabic, normalize_arabic  # noqa: E402
from spark.provenance import read_only_uri  # noqa: E402
from spark.retrieval import (  # noqa: E402
    build_fts_query,
    build_fts_query_narrow,
    build_fts_query_relaxed,
)
from spark.retrieval import search as ref_search  # noqa: E402
from spark.segment_index import SegmentIndex  # noqa: E402

SCORE_TOLERANCE = 1e-9
_MAX_MISMATCH_SAMPLES = 5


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
            f"missing={sorted(query_set - baseline_set)} extra={sorted(baseline_set - query_set)}"
        )


def load_judgments_csv(path: str | Path) -> dict[str, dict[str, str]]:
    """Load (query_id, pmid) -> label; fail closed on duplicates or conflicts."""
    judgments: dict[str, dict[str, str]] = {}
    seen_rows: dict[tuple[str, str], tuple[int, str]] = {}
    with open(path, newline="", encoding="utf-8") as handle:
        for line_number, row in enumerate(csv.DictReader(handle), start=2):
            qid = (row.get("query_id") or "").strip()
            pmid = (row.get("pmid") or "").strip()
            if not qid or not pmid:
                raise ValueError(f"empty query_id or pmid at line {line_number}")
            label = (row.get("adjudication_label") or row.get("initial_label") or "").strip()
            if label not in {"R", "N", "U"}:
                raise ValueError(
                    f"invalid judgment label for {qid}/{pmid} at line {line_number}: {label!r}"
                )
            key = (qid, pmid)
            if key in seen_rows:
                prev_line, prev_label = seen_rows[key]
                if prev_label != label:
                    raise ValueError(
                        f"conflicting duplicate judgment for {qid}/{pmid}: "
                        f"line {prev_line}={prev_label!r}, line {line_number}={label!r}"
                    )
                raise ValueError(
                    f"duplicate judgment for {qid}/{pmid}: "
                    f"line {prev_line} repeated at line {line_number}"
                )
            seen_rows[key] = (line_number, label)
            judgments.setdefault(qid, {})[pmid] = label
    if not judgments:
        raise ValueError("judgments CSV is empty")
    return judgments


def _build_expression(text: str, mode: str) -> str:
    if mode == "or":
        return build_fts_query_relaxed(text)
    if mode == "narrow":
        return build_fts_query_narrow(text)
    if mode == "and":
        return build_fts_query(text)
    raise ValueError(f"unsupported match mode: {mode!r}")


def _reference_full_results(
    connection: sqlite3.Connection, text: str, mode: str
) -> list[tuple[str, float]]:
    """Fetch ALL matching (pmid, bm25_score) rows with no LIMIT cap."""
    if contains_arabic(text):
        has_ar = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='docs_fts_ar'"
        ).fetchone()
        if has_ar is not None:
            norm_query = normalize_arabic(text)
            if norm_query.strip():
                ar_expr = _build_expression(norm_query, mode)
                ar_rows = connection.execute(
                    """SELECT d.pmid, bm25(docs_fts_ar) AS score
                    FROM docs_fts_ar JOIN docs AS d ON d.pmid=docs_fts_ar.pmid
                    WHERE docs_fts_ar MATCH ?
                    ORDER BY score, d.pmid""",
                    (ar_expr,),
                ).fetchall()
                if ar_rows:
                    return [(str(pmid), float(score)) for pmid, score in ar_rows]
    expr = _build_expression(text, mode)
    rows = connection.execute(
        """SELECT d.pmid, bm25(docs_fts) AS score
        FROM docs_fts JOIN docs AS d ON d.pmid=docs_fts.pmid
        WHERE docs_fts MATCH ?
        ORDER BY score, d.pmid""",
        (expr,),
    ).fetchall()
    return [(str(pmid), float(score)) for pmid, score in rows]


def _metrics(rankings, judgments) -> dict[str, float | int]:
    mrr10 = evaluate_run(rankings, judgments, mrr_cutoff=10, recall_cutoff=10, ndcg_cutoff=10)
    r1 = evaluate_run(rankings, judgments, mrr_cutoff=10, recall_cutoff=1, ndcg_cutoff=10)
    return {
        "mrr_at_10": mrr10["mrr"],
        "macro_recall_at_10": mrr10["macro_recall"],
        "micro_recall_at_10": mrr10["micro_recall"],
        "macro_recall_at_1": r1["macro_recall"],
        "micro_recall_at_1": r1["micro_recall"],
        # Legacy aliases retained explicitly for downstream compatibility; both are macro means.
        "recall_at_10": mrr10["macro_recall"],
        "recall_at_1": r1["macro_recall"],
        "ndcg_at_10": mrr10["ndcg"],
        "zero_result_queries": mrr10["zero_result_count"],
    }


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1)))))
    return ordered[index]


def run_reference(database, queries, modes, limit) -> dict:
    load_start = time.perf_counter()
    con = sqlite3.connect(read_only_uri(database), uri=True)
    con.execute("SELECT count(*) FROM docs_fts").fetchone()
    load_seconds = time.perf_counter() - load_start
    rankings: dict[str, dict[str, list]] = {m: {} for m in modes}
    latencies: dict[str, list[float]] = {m: [] for m in modes}
    full: dict[str, dict[str, list]] = {m: {} for m in modes}
    try:
        for mode in modes:
            for qid, text in queries:
                start = time.perf_counter()
                rows = ref_search(database, text, limit=limit, match_mode=mode)
                latencies[mode].append(time.perf_counter() - start)
                rankings[mode][qid] = [r["pmid"] for r in rows]
                full[mode][qid] = _reference_full_results(con, text, mode)
    finally:
        con.close()
    return {
        "engine": "reference_fts5",
        "load_seconds": load_seconds,
        "latencies": latencies,
        "rankings": rankings,
        "full": full,
        "truncation_limit_applied": False,
        "peak_rss_kb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "index_bytes": Path(database).stat().st_size,
        "sqlite_version": sqlite3.sqlite_version,
    }


def run_segment(index_dir, queries, modes, limit) -> dict:
    load_start = time.perf_counter()
    index = SegmentIndex(index_dir, verify_hashes=True)
    load_seconds = time.perf_counter() - load_start
    rankings: dict[str, dict[str, list]] = {m: {} for m in modes}
    latencies: dict[str, list[float]] = {m: [] for m in modes}
    full: dict[str, dict[str, list]] = {m: {} for m in modes}
    counters = {
        "segments_evaluated": 0,
        "segments_with_hits": 0,
        "postings_scanned": 0,
        "positions_examined": 0,
        "matched_phrase_slots": 0,
        "candidate_docs": 0,
    }
    try:
        for mode in modes:
            for qid, text in queries:
                start = time.perf_counter()
                rows, stats = index.search_with_stats(text, limit, match_mode=mode)
                latencies[mode].append(time.perf_counter() - start)
                rankings[mode][qid] = [r["pmid"] for r in rows]
                for key in counters:
                    counters[key] += getattr(stats, key)
                scored, _full_stats = index.evaluate_all(text, match_mode=mode)
                full[mode][qid] = [[pmid, score] for pmid, score in scored]
    finally:
        index.close()
    size = sum(p.stat().st_size for p in Path(index_dir).rglob("*") if p.is_file())
    return {
        "engine": "segment_mmap",
        "load_seconds": load_seconds,
        "latencies": latencies,
        "rankings": rankings,
        "full": full,
        "truncation_limit_applied": False,
        "counters": counters,
        "peak_rss_kb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "index_bytes": size,
        "sqlite_version": sqlite3.sqlite_version,
    }


def _compare_full_pair(
    r_full: list, s_full: list, tolerance: float = SCORE_TOLERANCE
) -> tuple[bool, bool, bool, bool, float]:
    """Compare full ``(pmid, score)`` lists across candidate/order/score layers."""
    r_pmids = [entry[0] for entry in r_full]
    s_pmids = [entry[0] for entry in s_full]
    cand_match = set(r_pmids) == set(s_pmids)
    order_match = r_pmids == s_pmids
    if not order_match:
        return cand_match, False, False, False, float("inf")
    exact_score = True
    max_diff = 0.0
    for (_rp, r_score), (_sp, s_score) in zip(r_full, s_full, strict=True):
        diff = abs(float(r_score) - float(s_score))
        if r_score != s_score:
            exact_score = False
        if diff > max_diff:
            max_diff = diff
    tol_match = max_diff <= tolerance
    return cand_match, order_match, exact_score, tol_match, max_diff


def _parity_report(ref: dict, seg: dict, queries, judgments, modes, limit) -> dict:
    qids = [qid for qid, _ in queries]
    report: dict = {
        "modes": {},
        "truncation_limit_applied": False,
        "score_tolerance": SCORE_TOLERANCE,
        "recall_label_note": (
            "macro_recall_at_* averages per-query recall across queries (also exposed "
            "under legacy recall_at_* keys); micro_recall_at_* pools numerator and "
            "denominator across all queries."
        ),
    }
    for mode in modes:
        exact_rank = exact_top1 = exact_cand = 0
        full_cand = full_order = full_exact_score = full_tol_score = 0
        max_abs_diff = 0.0
        total_ref_docs = total_seg_docs = 0
        mismatches_sample: list[dict] = []
        for qid in qids:
            r_list = ref["rankings"][mode][qid]
            s_list = seg["rankings"][mode][qid]
            if r_list == s_list:
                exact_rank += 1
            if r_list[:1] == s_list[:1]:
                exact_top1 += 1
            if set(r_list) == set(s_list):
                exact_cand += 1

            r_full = ref["full"][mode][qid]
            s_full = seg["full"][mode][qid]
            total_ref_docs += len(r_full)
            total_seg_docs += len(s_full)
            cm, om, es, tm, diff = _compare_full_pair(r_full, s_full)
            if cm:
                full_cand += 1
            if om:
                full_order += 1
            if es:
                full_exact_score += 1
            if tm:
                full_tol_score += 1
            if diff != float("inf") and diff > max_abs_diff:
                max_abs_diff = diff
            if not (cm and om and tm) and len(mismatches_sample) < _MAX_MISMATCH_SAMPLES:
                mismatches_sample.append({
                    "query_id": qid,
                    "candidate_set_match": cm,
                    "rank_order_match": om,
                    "score_within_tolerance_match": tm,
                    "ref_count": len(r_full),
                    "seg_count": len(s_full),
                    "max_score_abs_diff": None if diff == float("inf") else diff,
                })
        n = len(qids)
        ref_metrics = _metrics(ref["rankings"][mode], judgments)
        seg_metrics = _metrics(seg["rankings"][mode], judgments)
        rl, sl = ref["latencies"][mode], seg["latencies"][mode]
        report["modes"][mode] = {
            "queries": n,
            "limit": limit,
            "exact_rank_match": exact_rank / n,
            "exact_top1_match": exact_top1 / n,
            "exact_candidates_match": exact_cand / n,
            "full_candidate_set_match": full_cand / n,
            "full_rank_order_match": full_order / n,
            "full_exact_score_match": full_exact_score / n,
            "full_score_within_tolerance_match": full_tol_score / n,
            "full_score_order_mismatches": n - full_exact_score,
            "full_candidate_count_reference": total_ref_docs,
            "full_candidate_count_segment": total_seg_docs,
            "max_score_abs_diff": max_abs_diff,
            "mismatch_samples": mismatches_sample,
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
    modes = [m.strip() for m in args.modes.split(",") if m.strip()]
    if args.engine == "reference":
        return run_reference(args.database, queries, modes, args.limit)
    return run_segment(args.index, queries, modes, args.limit)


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

    modes = [m.strip() for m in args.modes.split(",") if m.strip()]
    results = {}
    for engine in ("reference", "segment"):
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as handle:
            out_path = handle.name
        try:
            cmd = [
                sys.executable,
                str(Path(__file__).resolve()),
                "--engine", engine,
                "--database", args.database,
                "--index", args.index,
                "--queries", args.queries,
                "--judgments", args.judgments,
                "--modes", ",".join(modes),
                "--limit", str(args.limit),
                "--json-out", out_path,
            ]
            subprocess.run(cmd, check=True)
            results[engine] = json.loads(Path(out_path).read_text(encoding="utf-8"))
        finally:
            if os.path.exists(out_path):
                os.unlink(out_path)

    report = _parity_report(results["reference"], results["segment"], queries, judgments,
                            modes, args.limit)
    report["environment"] = {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "sqlite": sqlite3.sqlite_version,
    }
    report["inputs"] = {
        "queries": args.queries,
        "judgments": args.judgments,
        "database": args.database,
        "index": args.index,
        "baseline": args.baseline,
        "limit": args.limit,
    }
    if baseline is not None:
        frozen_match = {}
        for mode in report["modes"]:
            same = sum(
                1 for qid in qids
                if results["reference"]["rankings"][mode][qid] == baseline.get(qid, [])
            )
            frozen_match[mode] = same / len(qids)
        report["live_reference_vs_frozen_baseline_match"] = frozen_match
    text = json.dumps(report, indent=1, sort_keys=True)
    if args.out:
        Path(args.out).write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

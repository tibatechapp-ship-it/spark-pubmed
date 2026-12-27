#!/usr/bin/env python3
"""Measure experiment E1 (OR-relaxed FTS5 matching) against the frozen baseline.

Runs BOTH arms through the same engine entry point (``spark.retrieval.search``,
``limit=100``) on the same frozen corpus and the same frozen E0-v1 judgments:

  * baseline arm: ``match_mode="and"``  (frozen baseline behaviour)
  * E1 arm:       ``match_mode="or"``   (experiment E1)

Fail-closed cross-checks before scoring:
  1. the baseline arm must reproduce the committed pilot rankings exactly;
  2. the derived adjudicated judgment labels must match the reference labels
     committed with the pilot baseline run (when provided).

Every metric is also recorded per query, never only as a group mean.
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import statistics
import time
from datetime import UTC, datetime
from pathlib import Path

from spark.eval_harness import evaluate_trec_run, write_trec_runfile
from spark.evaluation import evaluate_run
from spark.provenance import sha256_file
from spark.retrieval import search

JUDGMENT_FIELDS = ("adjudication_label", "initial_label")


def load_queries(path: Path) -> dict[str, str]:
    with path.open(encoding="utf-8") as fh:
        return {row["query_id"]: row["query_text"] for row in csv.DictReader(fh)}


def load_qrels(path: Path) -> dict[str, dict[str, str]]:
    qrels: dict[str, dict[str, str]] = {}
    with path.open(encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            label = next(
                (row[f].strip() for f in JUDGMENT_FIELDS if row.get(f, "").strip()), ""
            )
            if label in {"R", "N", "U"}:
                qrels.setdefault(row["query_id"], {})[row["pmid"]] = label
    return qrels


def run_arm(
    database: str, queries: dict[str, str], *, match_mode: str
) -> tuple[dict[str, list[str]], dict[str, float]]:
    search(database, next(iter(queries.values())), limit=1)  # warmup, untimed
    rankings: dict[str, list[str]] = {}
    latency: dict[str, float] = {}
    for qid in sorted(queries):
        start = time.perf_counter_ns()
        rows = search(database, queries[qid], limit=100, match_mode=match_mode)
        elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
        rankings[qid] = [str(row["pmid"]) for row in rows]
        latency[qid] = round(elapsed_ms, 3)
    return rankings, latency


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round(fraction * (len(ordered) - 1))))
    return ordered[index]


def bootstrap_ci(
    per_query_a: dict[str, dict[str, float | int]],
    per_query_b: dict[str, dict[str, float | int]],
    *,
    metric: str,
    samples: int,
    seed: int,
) -> dict[str, float]:
    qids = sorted(per_query_a)
    deltas = [per_query_b[q][metric] - per_query_a[q][metric] for q in qids]
    rng = random.Random(seed)
    boots: list[float] = []
    for _ in range(samples):
        sample = [deltas[rng.randrange(len(deltas))] for _ in deltas]
        boots.append(statistics.mean(sample))
    boots.sort()
    return {
        "point_estimate": statistics.mean(deltas),
        "ci95_low": boots[int(0.025 * (len(boots) - 1))],
        "ci95_high": boots[int(0.975 * (len(boots) - 1))],
        "resamples": samples,
        "seed": seed,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--queries", required=True)
    parser.add_argument("--judgments", required=True)
    parser.add_argument("--corpus-xml", required=True)
    parser.add_argument("--baseline-rankings", required=True)
    parser.add_argument("--reference-judgments-labels", default="")
    parser.add_argument("--out", required=True)
    parser.add_argument("--run-name", default="e1-or-relax")
    parser.add_argument("--code-commit", default="")
    parser.add_argument("--bootstrap-samples", type=int, default=10_000)
    parser.add_argument("--seed", type=int, default=20261227)
    args = parser.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    queries = load_queries(Path(args.queries))
    qrels = load_qrels(Path(args.judgments))
    if set(qrels) != set(queries) or len(qrels) != len(queries):
        raise SystemExit("fail-closed: queries and adjudicated judgments cover different sets")
    if any(not any(v == "R" for v in labels.values()) for labels in qrels.values()):
        raise SystemExit("fail-closed: every query needs at least one R judgment")

    # cross-check 1: derived labels equal the frozen pilot labels
    derived_labels = {qid: dict(sorted(labels.items())) for qid, labels in sorted(qrels.items())}
    (out / "judgments_labels.json").write_text(json.dumps(derived_labels) + "\n")
    if args.reference_judgments_labels:
        reference = json.loads(Path(args.reference_judgments_labels).read_text())
        if derived_labels != reference:
            raise SystemExit("fail-closed: derived labels differ from frozen pilot labels")

    # binary qrels for nDCG@10 / P@10 (R->1, N/U->0; disclosed approximation)
    binary_qrels: dict[str, dict[str, int]] = {
        qid: {pmid: (1 if label == "R" else 0) for pmid, label in labels.items()}
        for qid, labels in qrels.items()
    }
    qrels_path = out / "qrels_binary.trec"
    qrels_path.write_text(
        "".join(
            f"{qid} 0 {pmid} {grade}\n"
            for qid in sorted(binary_qrels)
            for pmid, grade in sorted(binary_qrels[qid].items())
        )
    )

    rankings_and, latency_and = run_arm(args.db, queries, match_mode="and")
    rankings_or, latency_or = run_arm(args.db, queries, match_mode="or")

    # cross-check 2: baseline arm reproduces the committed pilot run
    committed = json.loads(Path(args.baseline_rankings).read_text())
    if rankings_and != committed:
        differing = [qid for qid in committed if rankings_and.get(qid) != committed[qid]]
        raise SystemExit(f"fail-closed: baseline arm diverges on {differing}")

    (out / "rankings_baseline_and.json").write_text(json.dumps(rankings_and) + "\n")
    (out / "rankings_e1_or.json").write_text(json.dumps(rankings_or) + "\n")
    write_trec_runfile(out / "runfile_baseline_and.trec", f"{args.run_name}-and", rankings_and)
    write_trec_runfile(out / "runfile_e1_or.trec", f"{args.run_name}-or", rankings_or)

    eval_and = evaluate_run(rankings_and, qrels, mrr_cutoff=10, recall_cutoff=100)
    eval_or = evaluate_run(rankings_or, qrels, mrr_cutoff=10, recall_cutoff=100)
    trec_and = evaluate_trec_run(
        rankings_and, binary_qrels, ndcg_cutoff=10, mrr_cutoff=10, precision_cutoff=10
    )
    trec_or = evaluate_trec_run(
        rankings_or, binary_qrels, ndcg_cutoff=10, mrr_cutoff=10, precision_cutoff=10
    )

    comparison: dict[str, dict[str, object]] = {}
    regressions: list[dict[str, object]] = []
    for qid in sorted(queries):
        a, b = eval_and["per_query"][qid], eval_or["per_query"][qid]
        entry = {
            "result_count_and": a["result_count"],
            "result_count_or": b["result_count"],
            "mrr_and": a["mrr"],
            "mrr_or": b["mrr"],
            "pooled_recall_and": a["pooled_recall"],
            "pooled_recall_or": b["pooled_recall"],
            "ndcg_and": trec_and["per_query"][qid]["ndcg"],
            "ndcg_or": trec_or["per_query"][qid]["ndcg"],
            "p10_and": trec_and["per_query"][qid]["precision"],
            "p10_or": trec_or["per_query"][qid]["precision"],
            "latency_ms_and": latency_and[qid],
            "latency_ms_or": latency_or[qid],
        }
        comparison[qid] = entry
        if b["mrr"] < a["mrr"] or b["pooled_recall"] < a["pooled_recall"]:
            regressions.append({
                "query_id": qid,
                "mrr_and": a["mrr"],
                "mrr_or": b["mrr"],
                "pooled_recall_and": a["pooled_recall"],
                "pooled_recall_or": b["pooled_recall"],
            })

    boot = {
        "mrr_at_10": bootstrap_ci(
            eval_and["per_query"], eval_or["per_query"],
            metric="mrr", samples=args.bootstrap_samples, seed=args.seed,
        ),
        "pooled_recall_at_100": bootstrap_ci(
            eval_and["per_query"], eval_or["per_query"],
            metric="pooled_recall", samples=args.bootstrap_samples, seed=args.seed,
        ),
    }
    (out / "per_query_comparison.json").write_text(json.dumps(comparison, indent=2) + "\n")
    (out / "bootstrap_ci.json").write_text(json.dumps(boot, indent=2) + "\n")

    lat_and = list(latency_and.values())
    lat_or = list(latency_or.values())

    def arm_summary(ev: dict, tr: dict, lat: list[float]) -> dict[str, object]:
        return {
            "mrr_at_10": round(ev["mrr"], 6),
            "pooled_recall_at_100": round(ev["pooled_recall"], 6),
            "ndcg_at_10_binary": round(tr["ndcg@10"], 6),
            "precision_at_10_binary": round(tr["p@10"], 6),
            "zero_result_queries": ev["zero_result_count"],
            "unjudged_in_topn_total": ev["unjudged_in_topn_total"],
            "latency_ms_p50": round(statistics.median(lat), 3),
            "latency_ms_p95": round(percentile(lat, 0.95), 3),
            "latency_ms_max": round(max(lat), 3),
        }

    manifest = {
        "kind": "spark.experiment-run-manifest/v1",
        "run_name": args.run_name,
        "run_at_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "evaluation_set": {
            "version": "e0-v1 (frozen, unmodified)",
            "queries_csv_sha256": sha256_file(args.queries),
            "judgments_csv_sha256": sha256_file(args.judgments),
            "adjudicated_records": sum(len(v) for v in qrels.values()),
        },
        "corpus": {
            "design_disclosure": (
                "Pilot-only targeted slice (see frozen corpus_manifest.json); metrics are "
                "pilot-slice numbers, not full-corpus baselines."
            ),
            "db_sha256": sha256_file(args.db),
            "xml_sha256": sha256_file(args.corpus_xml),
        },
        "engine": {
            "name": "spark lexical FTS5/BM25",
            "code_commit": args.code_commit,
            "configuration": (
                "spark.retrieval.search limit=100 per query; baseline arm "
                "match_mode='and' (frozen), E1 arm match_mode='or'; startup excluded "
                "from latency; one timed call per query after warmup"
            ),
        },
        "anti_illusion_controls": {
            "e0_queries_modified": False,
            "judgments_modified": False,
            "anchor_titles_used_to_build_queries": False,
            "weights_tuned_on_test_set": False,
            "baseline_reproduction_enforced": "baseline arm must equal committed rankings",
            "paired_comparison": "per-query paired deltas recorded",
            "bootstrap": {"method": "percentile", **boot["mrr_at_10"]},
        },
        "summary": {
            "baseline_and": arm_summary(eval_and, trec_and, lat_and),
            "e1_or": arm_summary(eval_or, trec_or, lat_or),
        },
        "non_regressions": {
            "queries_with_metric_decrease": regressions,
            "decreased_query_count": len(regressions),
        },
    }
    (out / "experiment_run_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    sa, sb = manifest["summary"]["baseline_and"], manifest["summary"]["e1_or"]
    print("baseline(and):", json.dumps(sa))
    print("E1 (or):     ", json.dumps(sb))
    print("bootstrap MRR@10 delta:", json.dumps(boot["mrr_at_10"]))
    print("bootstrap Recall@100 delta:", json.dumps(boot["pooled_recall_at_100"]))
    print("regressed queries:", len(regressions))


if __name__ == "__main__":
    main()

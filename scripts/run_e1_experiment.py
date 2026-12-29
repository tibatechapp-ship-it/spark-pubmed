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
from spark.judgment_policies import (
    POLICIES,
    POLICY_DEFINITIONS,
    detect_regressions,
    evaluate_policy,
)
from spark.provenance import sha256_file
from spark.retrieval import search

JUDGMENT_FIELDS = ("adjudication_label", "initial_label")


def load_queries(path: Path) -> dict[str, str]:
    with path.open(encoding="utf-8") as fh:
        return {row["query_id"]: row["query_text"] for row in csv.DictReader(fh)}


def load_qrels(path: Path) -> dict[str, dict[str, str]]:
    qrels: dict[str, dict[str, str]] = {}
    seen: set[tuple[str, str]] = set()
    with path.open(encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            label = next(
                (row[f].strip() for f in JUDGMENT_FIELDS if row.get(f, "").strip()), ""
            )
            if label in {"R", "N", "U"}:
                pair = (row["query_id"], row["pmid"])
                if pair in seen:
                    raise ValueError(
                        f"duplicate judgment for query_id={pair[0]!r} pmid={pair[1]!r}: "
                        "rejecting the file instead of silently dropping a label")
                seen.add(pair)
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
    parser.add_argument(
        "--r1-dir",
        default="",
        help=(
            "previous run directory for fail-closed determinism cross-checks: "
            "rankings must be identical, and strict-policy pooled nDCG/P@10 "
            "must equal the r1 manifest summary"
        ),
    )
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

    # binary qrels for continuity with run r1 (strict policy: R->1, N/U->0;
    # the U-handling policy itself is now explicit -- see judgment_policies)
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

    # cross-check 3: run-to-run determinism against the committed r1 artifacts
    r1_manifest: dict | None = None
    if args.r1_dir:
        r1_dir = Path(args.r1_dir)
        r1_and = json.loads((r1_dir / "rankings_baseline_and.json").read_text())
        r1_or = json.loads((r1_dir / "rankings_e1_or.json").read_text())
        if rankings_and != r1_and:
            raise SystemExit("fail-closed: baseline rankings differ from r1 artifacts")
        if rankings_or != r1_or:
            raise SystemExit("fail-closed: E1 arm rankings differ from r1 artifacts")
        r1_manifest = json.loads((r1_dir / "experiment_run_manifest.json").read_text())

    (out / "rankings_baseline_and.json").write_text(json.dumps(rankings_and) + "\n")
    (out / "rankings_e1_or.json").write_text(json.dumps(rankings_or) + "\n")
    write_trec_runfile(out / "runfile_baseline_and.trec", f"{args.run_name}-and", rankings_and)
    write_trec_runfile(out / "runfile_e1_or.trec", f"{args.run_name}-or", rankings_or)

    # R-only metrics: MRR@10 and pooled Recall@100 are U-invariant by construction
    eval_and = evaluate_run(rankings_and, qrels, mrr_cutoff=10, recall_cutoff=100)
    eval_or = evaluate_run(rankings_or, qrels, mrr_cutoff=10, recall_cutoff=100)

    # explicit judgment policies for the binary nDCG@10 / P@10 family
    arm_rankings = {"baseline_and": rankings_and, "e1_or": rankings_or}
    policy_eval: dict[str, dict[str, dict]] = {
        arm: {policy: evaluate_policy(arm_rankings[arm], qrels, policy) for policy in POLICIES}
        for arm in arm_rankings
    }

    # equivalence check: strict policy reproduces the legacy binary scoring path
    trec_and = evaluate_trec_run(
        rankings_and, binary_qrels, ndcg_cutoff=10, mrr_cutoff=10, precision_cutoff=10
    )
    trec_or = evaluate_trec_run(
        rankings_or, binary_qrels, ndcg_cutoff=10, mrr_cutoff=10, precision_cutoff=10
    )
    for arm, trec in (("baseline_and", trec_and), ("e1_or", trec_or)):
        strict = policy_eval[arm]["strict"]
        if (
            abs(strict["ndcg@10"] - trec["ndcg@10"]) > 1e-12
            or abs(strict["p@10"] - trec["p@10"]) > 1e-12
        ):
            raise SystemExit(f"fail-closed: strict policy diverges from legacy binary scoring ({arm})")

    # cross-check 4: strict pooled figures must equal the committed r1 numbers
    if r1_manifest is not None:
        for arm, r1_key in (("baseline_and", "baseline_and"), ("e1_or", "e1_or")):
            r1_summary = r1_manifest["summary"][r1_key]
            strict = policy_eval[arm]["strict"]
            if (
                round(strict["ndcg@10"], 6) != r1_summary["ndcg_at_10_binary"]
                or round(strict["p@10"], 6) != r1_summary["precision_at_10_binary"]
            ):
                raise SystemExit(f"fail-closed: strict-policy figures differ from r1 manifest ({arm})")

    # review fix #2: regression scope = every metric under every policy
    regressions = detect_regressions(
        eval_and["per_query"], eval_or["per_query"],
        {"mrr@10": "mrr", "recall@100": "recall"},
    )
    regressions += detect_regressions(
        policy_eval["baseline_and"]["strict"]["per_query"],
        policy_eval["e1_or"]["strict"]["per_query"],
        {"ndcg@10[strict]": "ndcg", "p@10[strict]": "p10"},
    )
    regressions += detect_regressions(
        policy_eval["baseline_and"]["unjudged_excluded"]["per_query"],
        policy_eval["e1_or"]["unjudged_excluded"]["per_query"],
        {"ndcg@10[unjudged_excluded]": "ndcg", "p@10[unjudged_excluded]": "p10"},
    )
    regressions += detect_regressions(
        policy_eval["baseline_and"]["optimistic"]["per_query"],
        policy_eval["e1_or"]["optimistic"]["per_query"],
        {"ndcg@10[optimistic]": "ndcg", "p@10[optimistic]": "p10"},
    )
    by_metric: dict[str, list] = {}
    for event in regressions:
        by_metric.setdefault(str(event["metric"]), []).append(event)
    regression_report = {
        "claim_scope": (
            "strict decrease per query, per metric, per judgment policy; MRR@10 and "
            "macro Recall@100 are U-invariant (R-only); P@10[unjudged_excluded] "
            "events are skipped where the metric is undefined on either arm"
        ),
        "by_metric": by_metric,
        "counts_by_metric": {name: len(events) for name, events in by_metric.items()},
        "total_regression_events": len(regressions),
    }
    (out / "regression_report.json").write_text(json.dumps(regression_report, indent=2) + "\n")

    # review fix #3: how much of the top-10 is actually adjudicated, per arm
    def top10_view(arm: str) -> dict[str, object]:
        strict_pq = policy_eval[arm]["strict"]["per_query"]
        counts = [int(row["unjudged_in_top10"]) for row in strict_pq.values()]
        return {
            "unjudged_in_top10_total": policy_eval[arm]["strict"]["unjudged_in_top10_total"],
            "u_in_top10_total": policy_eval[arm]["strict"]["u_in_top10_total"],
            "queries_with_any_unjudged_in_top10": sum(1 for c in counts if c > 0),
            "unjudged_in_top10_median": statistics.median(counts),
            "unjudged_in_top10_max": max(counts),
            "p10_unjudged_excluded": policy_eval[arm]["unjudged_excluded"]["p@10"],
            "p10_undefined_query_count": policy_eval[arm]["unjudged_excluded"]["p10_undefined_query_count"],
        }

    unjudged_top10_analysis = {
        "caveat": (
            "OR relaxation retrieves the full pool per query, so top-100 unjudged mass "
            "grows by design; the decision-relevant window is the top-10, reported here "
            "per arm under the strict grades with the U-excluded P@10 beside it"
        ),
        "baseline_and": top10_view("baseline_and"),
        "e1_or": top10_view("e1_or"),
    }
    (out / "unjudged_top10_analysis.json").write_text(
        json.dumps(unjudged_top10_analysis, indent=2) + "\n"
    )

    # per-query comparison: paired fields for every metric under every policy
    comparison: dict[str, dict[str, object]] = {}
    for qid in sorted(queries):
        a, b = eval_and["per_query"][qid], eval_or["per_query"][qid]
        entry: dict[str, object] = {
            "result_count_and": a["result_count"],
            "result_count_or": b["result_count"],
            "mrr_and": a["mrr"],
            "mrr_or": b["mrr"],
            "recall_and": a["recall"],
            "recall_or": b["recall"],
            "latency_ms_and": latency_and[qid],
            "latency_ms_or": latency_or[qid],
            "judged_in_top10_and": policy_eval["baseline_and"]["strict"]["per_query"][qid]["judged_in_top10"],
            "judged_in_top10_or": policy_eval["e1_or"]["strict"]["per_query"][qid]["judged_in_top10"],
            "unjudged_in_top10_and": policy_eval["baseline_and"]["strict"]["per_query"][qid]["unjudged_in_top10"],
            "unjudged_in_top10_or": policy_eval["e1_or"]["strict"]["per_query"][qid]["unjudged_in_top10"],
            "u_in_top10_and": policy_eval["baseline_and"]["strict"]["per_query"][qid]["u_in_top10"],
            "u_in_top10_or": policy_eval["e1_or"]["strict"]["per_query"][qid]["u_in_top10"],
        }
        for arm_key, arm in (("and", "baseline_and"), ("or", "e1_or")):
            for policy in POLICIES:
                pq = policy_eval[arm][policy]["per_query"][qid]
                tag = {"strict": "strict", "unjudged_excluded": "excl", "optimistic": "opt"}[policy]
                entry[f"ndcg_{tag}_{arm_key}"] = pq["ndcg"]
                entry[f"p10_{tag}_{arm_key}"] = pq["p10"]
        comparison[qid] = entry
    (out / "per_query_comparison.json").write_text(json.dumps(comparison, indent=2) + "\n")

    boot = {
        "mrr_at_10": bootstrap_ci(
            eval_and["per_query"], eval_or["per_query"],
            metric="mrr", samples=args.bootstrap_samples, seed=args.seed,
        ),
        "macro_recall_at_100": bootstrap_ci(
            eval_and["per_query"], eval_or["per_query"],
            metric="recall", samples=args.bootstrap_samples, seed=args.seed,
        ),
    }
    (out / "bootstrap_ci.json").write_text(json.dumps(boot, indent=2) + "\n")

    # review fix #1: judgment-policy sensitivity analysis
    def policy_view(arm: str, policy: str) -> dict[str, object]:
        ev = policy_eval[arm][policy]
        return {
            "ndcg@10": round(ev["ndcg@10"], 6),
            "p@10": None if ev["p@10"] is None else round(ev["p@10"], 6),
            "p10_defined_query_count": ev["p10_defined_query_count"],
            "p10_undefined_query_count": ev["p10_undefined_query_count"],
        }

    deltas_per_policy: dict[str, dict[str, float | None]] = {}
    for policy in POLICIES:
        base, arm = policy_eval["baseline_and"][policy], policy_eval["e1_or"][policy]
        d_ndcg = arm["ndcg@10"] - base["ndcg@10"]
        if base["p@10"] is None or arm["p@10"] is None:
            d_p10: float | None = None
        else:
            d_p10 = arm["p@10"] - base["p@10"]
        deltas_per_policy[policy] = {
            "d_ndcg@10": round(d_ndcg, 6),
            "d_p@10": None if d_p10 is None else round(d_p10, 6),
        }
    label_counts = {"R": 0, "N": 0, "U": 0}
    for labels in qrels.values():
        for label in labels.values():
            label_counts[label] += 1
    policy_analysis = {
        "policies": POLICY_DEFINITIONS,
        "label_counts": label_counts,
        "u_invariant_note": (
            "MRR@10 and macro Recall@100 are computed R-only in spark.evaluation and "
            "are therefore identical under every policy; the sensitivity analysis "
            "applies to the binary nDCG@10 / P@10 family"
        ),
        "per_arm_per_policy": {
            arm: {policy: policy_view(arm, policy) for policy in POLICIES}
            for arm in arm_rankings
        },
        "deltas_e1_minus_baseline_per_policy": deltas_per_policy,
    }
    (out / "judgment_policy_analysis.json").write_text(
        json.dumps(policy_analysis, indent=2) + "\n"
    )

    lat_and = list(latency_and.values())
    lat_or = list(latency_or.values())

    def arm_summary(ev: dict, arm: str, lat: list[float]) -> dict[str, object]:
        strict = policy_eval[arm]["strict"]
        return {
            "mrr_at_10": round(ev["mrr"], 6),
            "macro_recall_at_100": round(ev["macro_recall"], 6),
            "pooled_recall_at_100": round(ev["pooled_recall"], 6),
            "ndcg_at_10_binary": round(strict["ndcg@10"], 6),
            "precision_at_10_binary": round(strict["p@10"], 6),
            "zero_result_queries": ev["zero_result_count"],
            "unjudged_in_topn_total": ev["unjudged_in_topn_total"],
            "unjudged_in_top10_total": strict["unjudged_in_top10_total"],
            "judgment_policies": {policy: policy_view(arm, policy) for policy in POLICIES},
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
            "r1_determinism_enforced": (
                "both arms must byte-equal the r1 rankings, and strict-policy pooled "
                "nDCG@10 / P@10 must equal the r1 manifest summary"
                if r1_manifest is not None
                else "not exercised (no --r1-dir provided)"
            ),
            "paired_comparison": "per-query paired deltas recorded",
            "bootstrap": {
                "method": "percentile",
                "scope": "U-invariant R-only metrics only (MRR@10, macro Recall@100)",
                **boot["mrr_at_10"],
            },
        },
        "review_fixes": {
            "u_policy_separation": (
                "U no longer silently collapsed into N: nDCG@10 / P@10 evaluated under "
                "strict, unjudged_excluded, and optimistic policies with paired deltas"
            ),
            "non_regression_scope_expanded": (
                "regression detection now covers MRR@10, Recall@100, and nDCG@10 / P@10 "
                "under every judgment policy; see regression_report.json"
            ),
            "top10_unjudged_analysis": (
                "per-arm top-10 adjudication coverage and U-excluded P@10; see "
                "unjudged_top10_analysis.json"
            ),
        },
        "summary": {
            "baseline_and": arm_summary(eval_and, "baseline_and", lat_and),
            "e1_or": arm_summary(eval_or, "e1_or", lat_or),
        },
        "non_regressions": {
            "report_file": "regression_report.json",
            "counts_by_metric": regression_report["counts_by_metric"],
            "total_regression_events": len(regressions),
            "claim_scope": regression_report["claim_scope"],
        },
    }
    if r1_manifest is not None:
        manifest["supersedes_interpretation_of"] = {
            "run_name": r1_manifest["run_name"],
            "note": (
                "r1 raw rankings remain valid (byte-equal here); r1 binary-metric "
                "interpretation (U=0 implicit) is superseded by this run's explicit "
                "policy sensitivity analysis"
            ),
        }
    (out / "experiment_run_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    sa, sb = manifest["summary"]["baseline_and"], manifest["summary"]["e1_or"]
    print("baseline(and):", json.dumps(sa))
    print("E1 (or):     ", json.dumps(sb))
    print("bootstrap MRR@10 delta:", json.dumps(boot["mrr_at_10"]))
    print("bootstrap macro Recall@100 delta:", json.dumps(boot["macro_recall_at_100"]))
    print("policy deltas (E1 - baseline):", json.dumps(deltas_per_policy))
    print("regression events by metric:", json.dumps(regression_report["counts_by_metric"]))


if __name__ == "__main__":
    main()

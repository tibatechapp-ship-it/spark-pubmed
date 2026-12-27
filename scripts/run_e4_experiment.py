#!/usr/bin/env python3
"""Measure experiment E4 (generic-word-filtered strict AND) against the frozen baseline.

Runs BOTH arms through the same engine entry point (``spark.retrieval.search``,
``limit=100``) on the same frozen corpus and the same frozen E0-v1 judgments:

  * baseline arm: ``match_mode="and"``    (frozen baseline behaviour)
  * E4 arm:       ``match_mode="narrow"`` (pre-registered generic words dropped,
                    remaining content tokens keep strict AND semantics)

The generic-word list is PRE-REGISTERED: derived from phase-1 diagnosis killer
classes (interrogatives/auxiliaries dominate) plus standard IR function-word
conventions. It was fixed before any E4 measurement, is never iterated against
E0 relevance judgments, and content words are never removed even when the
diagnosis flags them as killers.

Fail-closed cross-checks before scoring:
  1. the baseline arm must reproduce the committed pilot rankings exactly;
  2. the derived adjudicated judgment labels must match the reference labels
     committed with the pilot baseline run (when provided);
  3. the strict policy must reproduce the legacy binary scoring path.

Every metric is recorded per query, never only as a group mean.
"""
from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

_SCRIPTS = Path(__file__).resolve().parent
if str(_SCRIPTS) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS))

from run_e1_experiment import (  # noqa: E402
    bootstrap_ci,
    load_queries,
    load_qrels,
    percentile,
)

from spark.eval_harness import evaluate_trec_run, write_trec_runfile  # noqa: E402
from spark.evaluation import evaluate_run  # noqa: E402
from spark.judgment_policies import (  # noqa: E402
    POLICIES,
    POLICY_DEFINITIONS,
    detect_regressions,
    evaluate_policy,
)
from spark.provenance import sha256_file  # noqa: E402
from spark.retrieval import (  # noqa: E402
    GENERIC_QUERY_WORDS,
    _generic_lookup_form,
    build_fts_query_narrow,
    search,
)

_LOOKUP_STRIP = "?!.,;:'\"()[]{}"


def dropped_tokens(query: str) -> list[str]:
    return [
        token
        for token in query.split()
        if token.strip(_LOOKUP_STRIP).lower() in GENERIC_QUERY_WORDS
    ]


def narrow_expression_or_none(query: str) -> str | None:
    try:
        return build_fts_query_narrow(query)
    except ValueError as exc:
        if "query contains only generic words" in str(exc):
            return None
        raise


def run_arm_baseline(
    database: str, queries: dict[str, str]
) -> tuple[dict[str, list[str]], dict[str, float]]:
    search(database, next(iter(queries.values())), limit=1)  # warmup, untimed
    rankings: dict[str, list[str]] = {}
    latency: dict[str, float] = {}
    for qid in sorted(queries):
        start = time.perf_counter_ns()
        rows = search(database, queries[qid], limit=100, match_mode="and")
        elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
        rankings[qid] = [str(row["pmid"]) for row in rows]
        latency[qid] = round(elapsed_ms, 3)
    return rankings, latency


def run_arm_narrow(
    database: str, queries: dict[str, str]
) -> tuple[dict[str, list[str]], dict[str, float], dict[str, str | None]]:
    """E4 arm; a query left with zero content tokens fails closed to no results."""
    search(database, "mortality", limit=1, match_mode="narrow")  # warmup, untimed
    rankings: dict[str, list[str]] = {}
    latency: dict[str, float] = {}
    fail_closed_notes: dict[str, str | None] = {}
    for qid in sorted(queries):
        try:
            start = time.perf_counter_ns()
            rows = search(database, queries[qid], limit=100, match_mode="narrow")
            elapsed_ms = (time.perf_counter_ns() - start) / 1_000_000
            rankings[qid] = [str(row["pmid"]) for row in rows]
            latency[qid] = round(elapsed_ms, 3)
            fail_closed_notes[qid] = None
        except ValueError as exc:
            if "query contains only generic words" not in str(exc):
                raise
            rankings[qid] = []
            fail_closed_notes[qid] = str(exc)
    return rankings, latency, fail_closed_notes


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True)
    parser.add_argument("--queries", required=True)
    parser.add_argument("--judgments", required=True)
    parser.add_argument("--corpus-xml", required=True)
    parser.add_argument("--baseline-rankings", required=True)
    parser.add_argument("--reference-judgments-labels", default="")
    parser.add_argument("--out", required=True)
    parser.add_argument("--run-name", default="e4-generic-narrow")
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

    # binary qrels for the strict-policy equivalence check (R->1, N/U->0)
    binary_qrels: dict[str, dict[str, int]] = {
        qid: {pmid: (1 if label == "R" else 0) for pmid, label in labels.items()}
        for qid, labels in qrels.items()
    }
    (out / "qrels_binary.trec").write_text(
        "".join(
            f"{qid} 0 {pmid} {grade}\n"
            for qid in sorted(binary_qrels)
            for pmid, grade in sorted(binary_qrels[qid].items())
        )
    )

    rankings_and, latency_and = run_arm_baseline(args.db, queries)
    rankings_e4, latency_e4, fail_closed_notes = run_arm_narrow(args.db, queries)

    # cross-check 2: baseline arm reproduces the committed pilot run
    committed = json.loads(Path(args.baseline_rankings).read_text())
    if rankings_and != committed:
        differing = [qid for qid in committed if rankings_and.get(qid) != committed[qid]]
        raise SystemExit(f"fail-closed: baseline arm diverges on {differing}")

    (out / "rankings_baseline_and.json").write_text(json.dumps(rankings_and) + "\n")
    (out / "rankings_e4_narrow.json").write_text(json.dumps(rankings_e4) + "\n")
    write_trec_runfile(out / "runfile_baseline_and.trec", f"{args.run_name}-and", rankings_and)
    write_trec_runfile(out / "runfile_e4_narrow.trec", f"{args.run_name}-narrow", rankings_e4)

    # E4 transparency: what the pre-registered filter actually did, per query
    filter_trace = {
        qid: {
            "dropped_tokens": dropped_tokens(queries[qid]),
            "kept_token_count": len(queries[qid].split()) - len(dropped_tokens(queries[qid])),
            "e4_fts_expression": narrow_expression_or_none(queries[qid]),
            "fail_closed_note": fail_closed_notes[qid],
        }
        for qid in sorted(queries)
    }
    (out / "e4_filter_trace.json").write_text(json.dumps(filter_trace, indent=2) + "\n")

    # R-only metrics: MRR@10 and pooled Recall@100 are U-invariant by construction
    eval_and = evaluate_run(rankings_and, qrels, mrr_cutoff=10, recall_cutoff=100)
    eval_e4 = evaluate_run(rankings_e4, qrels, mrr_cutoff=10, recall_cutoff=100)

    # explicit judgment policies for the binary nDCG@10 / P@10 family
    arm_rankings = {"baseline_and": rankings_and, "e4_narrow": rankings_e4}
    policy_eval: dict[str, dict[str, dict]] = {
        arm: {policy: evaluate_policy(arm_rankings[arm], qrels, policy) for policy in POLICIES}
        for arm in arm_rankings
    }

    # equivalence check: strict policy reproduces the legacy binary scoring path
    trec_and = evaluate_trec_run(
        rankings_and, binary_qrels, ndcg_cutoff=10, mrr_cutoff=10, precision_cutoff=10
    )
    trec_e4 = evaluate_trec_run(
        rankings_e4, binary_qrels, ndcg_cutoff=10, mrr_cutoff=10, precision_cutoff=10
    )
    for arm, trec in (("baseline_and", trec_and), ("e4_narrow", trec_e4)):
        strict = policy_eval[arm]["strict"]
        if (
            abs(strict["ndcg@10"] - trec["ndcg@10"]) > 1e-12
            or abs(strict["p@10"] - trec["p@10"]) > 1e-12
        ):
            raise SystemExit(f"fail-closed: strict policy diverges from legacy binary scoring ({arm})")

    # regression scope = every metric under every policy
    regressions = detect_regressions(
        eval_and["per_query"], eval_e4["per_query"],
        {"mrr@10": "mrr", "pooled_recall@100": "pooled_recall"},
    )
    regressions += detect_regressions(
        policy_eval["baseline_and"]["strict"]["per_query"],
        policy_eval["e4_narrow"]["strict"]["per_query"],
        {"ndcg@10[strict]": "ndcg", "p@10[strict]": "p10"},
    )
    regressions += detect_regressions(
        policy_eval["baseline_and"]["unjudged_excluded"]["per_query"],
        policy_eval["e4_narrow"]["unjudged_excluded"]["per_query"],
        {"ndcg@10[unjudged_excluded]": "ndcg", "p@10[unjudged_excluded]": "p10"},
    )
    regressions += detect_regressions(
        policy_eval["baseline_and"]["optimistic"]["per_query"],
        policy_eval["e4_narrow"]["optimistic"]["per_query"],
        {"ndcg@10[optimistic]": "ndcg", "p@10[optimistic]": "p10"},
    )
    by_metric: dict[str, list] = {}
    for event in regressions:
        by_metric.setdefault(str(event["metric"]), []).append(event)
    regression_report = {
        "claim_scope": (
            "strict decrease per query, per metric, per judgment policy; MRR@10 and "
            "pooled Recall@100 are U-invariant (R-only); P@10[unjudged_excluded] "
            "events are skipped where the metric is undefined on either arm"
        ),
        "by_metric": by_metric,
        "counts_by_metric": {name: len(events) for name, events in by_metric.items()},
        "total_regression_events": len(regressions),
    }
    (out / "regression_report.json").write_text(json.dumps(regression_report, indent=2) + "\n")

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

    (out / "unjudged_top10_analysis.json").write_text(
        json.dumps(
            {
                "caveat": (
                    "the decision-relevant adjudication window is the top-10; reported "
                    "per arm under the strict grades with the U-excluded P@10 beside it"
                ),
                "baseline_and": top10_view("baseline_and"),
                "e4_narrow": top10_view("e4_narrow"),
            },
            indent=2,
        )
        + "\n"
    )

    # per-query comparison: paired fields for every metric under every policy
    comparison: dict[str, dict[str, object]] = {}
    for qid in sorted(queries):
        a, b = eval_and["per_query"][qid], eval_e4["per_query"][qid]
        entry: dict[str, object] = {
            "result_count_and": a["result_count"],
            "result_count_e4": b["result_count"],
            "mrr_and": a["mrr"],
            "mrr_e4": b["mrr"],
            "pooled_recall_and": a["pooled_recall"],
            "pooled_recall_e4": b["pooled_recall"],
            "latency_ms_and": latency_and[qid],
            "latency_ms_e4": latency_e4.get(qid, 0.0),
            "dropped_tokens": filter_trace[qid]["dropped_tokens"],
            "fail_closed_note": fail_closed_notes[qid],
        }
        for arm_key, arm in (("and", "baseline_and"), ("e4", "e4_narrow")):
            for policy in POLICIES:
                pq = policy_eval[arm][policy]["per_query"][qid]
                tag = {"strict": "strict", "unjudged_excluded": "excl", "optimistic": "opt"}[policy]
                entry[f"ndcg_{tag}_{arm_key}"] = pq["ndcg"]
                entry[f"p10_{tag}_{arm_key}"] = pq["p10"]
        comparison[qid] = entry
    (out / "per_query_comparison.json").write_text(json.dumps(comparison, indent=2) + "\n")

    boot = {
        "mrr_at_10": bootstrap_ci(
            eval_and["per_query"], eval_e4["per_query"],
            metric="mrr", samples=args.bootstrap_samples, seed=args.seed,
        ),
        "pooled_recall_at_100": bootstrap_ci(
            eval_and["per_query"], eval_e4["per_query"],
            metric="pooled_recall", samples=args.bootstrap_samples, seed=args.seed,
        ),
    }
    (out / "bootstrap_ci.json").write_text(json.dumps(boot, indent=2) + "\n")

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
        base, arm = policy_eval["baseline_and"][policy], policy_eval["e4_narrow"][policy]
        d_p10: float | None
        if base["p@10"] is None or arm["p@10"] is None:
            d_p10 = None
        else:
            d_p10 = arm["p@10"] - base["p@10"]
        deltas_per_policy[policy] = {
            "d_ndcg@10": round(arm["ndcg@10"] - base["ndcg@10"], 6),
            "d_p@10": None if d_p10 is None else round(d_p10, 6),
        }
    label_counts = {"R": 0, "N": 0, "U": 0}
    for labels in qrels.values():
        for label in labels.values():
            label_counts[label] += 1
    (out / "judgment_policy_analysis.json").write_text(
        json.dumps(
            {
                "policies": POLICY_DEFINITIONS,
                "label_counts": label_counts,
                "u_invariant_note": (
                    "MRR@10 and pooled Recall@100 are computed R-only in spark.evaluation and "
                    "are therefore identical under every policy; the sensitivity analysis "
                    "applies to the binary nDCG@10 / P@10 family"
                ),
                "per_arm_per_policy": {
                    arm: {policy: policy_view(arm, policy) for policy in POLICIES}
                    for arm in arm_rankings
                },
                "deltas_e4_minus_baseline_per_policy": deltas_per_policy,
            },
            indent=2,
        )
        + "\n"
    )

    lat_and = list(latency_and.values())
    lat_e4 = [v for v in latency_e4.values() if v > 0]

    def arm_summary(ev: dict, arm: str, lat: list[float]) -> dict[str, object]:
        strict = policy_eval[arm]["strict"]
        return {
            "mrr_at_10": round(ev["mrr"], 6),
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
                "match_mode='and' (frozen), E4 arm match_mode='narrow' "
                "(pre-registered generic words dropped, content tokens keep strict "
                "AND); startup excluded from latency; one timed call per query "
                "after warmup; fail-closed all-generic queries recorded as zero "
                "results with note and excluded from E4 latency percentiles"
            ),
        },
        "pre_registered_design": {
            "generic_word_list_provenance": (
                "phase-1 diagnosis killer classes (interrogatives/auxiliaries dominate: "
                "Does x7, What x3, Which x2, How, Do, have) plus standard IR function-word "
                "conventions; fixed before any E4 measurement; never iterated against E0 "
                "relevance judgments; content killers (stratify, tumour, predict, reduce, "
                "PD-1) deliberately NOT removed; negation words (not/no/nor/without/never) "
                "deliberately NOT removed"
            ),
            "generic_word_count": len(GENERIC_QUERY_WORDS),
            "single_run_no_iteration": True,
            "filter_trace_file": "e4_filter_trace.json",
        },
        "anti_illusion_controls": {
            "e0_queries_modified": False,
            "judgments_modified": False,
            "anchor_titles_used_to_build_queries": False,
            "weights_tuned_on_test_set": False,
            "baseline_reproduction_enforced": "baseline arm must equal committed rankings",
            "paired_comparison": "per-query paired deltas recorded",
            "bootstrap": {
                "method": "percentile",
                "scope": "U-invariant R-only metrics only (MRR@10, pooled Recall@100)",
                **boot["mrr_at_10"],
            },
        },
        "summary": {
            "baseline_and": arm_summary(eval_and, "baseline_and", lat_and),
            "e4_narrow": arm_summary(eval_e4, "e4_narrow", lat_e4),
        },
        "non_regressions": {
            "report_file": "regression_report.json",
            "counts_by_metric": regression_report["counts_by_metric"],
            "total_regression_events": len(regressions),
            "claim_scope": regression_report["claim_scope"],
        },
    }
    (out / "experiment_run_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")

    sa, sb = manifest["summary"]["baseline_and"], manifest["summary"]["e4_narrow"]
    print("baseline(and):", json.dumps(sa))
    print("E4 (narrow):  ", json.dumps(sb))
    print("bootstrap MRR@10 delta:", json.dumps(boot["mrr_at_10"]))
    print("bootstrap Recall@100 delta:", json.dumps(boot["pooled_recall_at_100"]))
    print("policy deltas (E4 - baseline):", json.dumps(deltas_per_policy))
    print("regression events by metric:", json.dumps(regression_report["counts_by_metric"]))


if __name__ == "__main__":
    main()

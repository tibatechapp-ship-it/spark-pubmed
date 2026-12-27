"""Resume the AC-2.2 full-judged evaluation from the surviving store.

The original run (lost local commits) used a CLI whose evaluate-trec accepted
--query-fields/--match-mode; current main moved match-mode onto `search`
(and/or) and scores runfiles through evaluate-trec. The store itself survived
the sandbox recycles (gen-000024, 46,336 docs, 24/24 ingest files), so this
script skips the rebuild entirely:

1. regenerate the lost filtered qrels from the raw NIST qrels restricted to
   PMIDs actually present in the store (same rule as the corpus builder);
2. generate runfiles per arm through spark.retrieval.search — "all"=and
   (strict, frozen baseline) and "any"=or (E1 relaxed) — then score each
   through the CLI evaluate-trec --runfile path so metrics.json,
   freeze_manifest.json and the ir-measures crosscheck reproduce the original
   artifact structure exactly;
3. latency measurement per arm, merged into latency.json;
4. compare fresh metrics against the surviving lost-run copies.
"""
from __future__ import annotations

import json
import shutil
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, "/home/z/my-project/scripts")

from e0_common import (  # noqa: E402
    BUILD,
    REPO,
    load_qrels,
    select_topics_2015,
    select_topics_2016,
)

from spark import eval_harness  # noqa: E402
from spark.retrieval import search  # noqa: E402
from spark.snapshot_manager import SnapshotStore  # noqa: E402

ARTIFACTS = REPO / "docs/e0/results/e0-fulljudged-2026-12-26"
STORE = BUILD / "fulljudged-store"
SAMPLE_TOPICS = Path("/home/z/my-project/download/spark-implementation/e0-sample-results")
EXPECTED = {"cds2015": 37789, "cds2016": 24720}


def regenerate_qrels() -> dict[str, int]:
    import sqlite3

    db_path = Path(SnapshotStore(STORE).active_path())
    con = sqlite3.connect(db_path)
    try:
        store_pmids = {str(pmid) for (pmid,) in con.execute("SELECT pmid FROM docs")}
    finally:
        con.close()
    print(f"store: {db_path.parent.name}/{db_path.name} -> {len(store_pmids)} docs", flush=True)

    counts: dict[str, int] = {}
    for name, qrels_file, topics in (
        ("cds2015", BUILD / "qrels-2015.txt", select_topics_2015()),
        ("cds2016", BUILD / "qrels-2016.txt", select_topics_2016()),
    ):
        qrels = load_qrels(qrels_file)
        lines: list[str] = []
        for topic in topics:
            topic_id = topic["number"]
            for pmid, label in sorted(qrels.get(topic_id, {}).items()):
                if pmid in store_pmids:
                    lines.append(f"{topic_id} 0 {pmid} {label}")
        target = ARTIFACTS / f"qrels-{name}-fulljudged.txt"
        target.write_text("".join(line + "\n" for line in lines), encoding="utf-8")
        counts[name] = len(lines)
        print(f"qrels {name}: kept={len(lines)} (expected {EXPECTED[name]})", flush=True)
    return counts


def main() -> int:
    raise SystemExit(
        "obsolete: the surviving store was built by reading TREC PMCIDs as PMIDs; "
        "rebuild with build_e0_fulljudged_corpus.py"
    )
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    counts = regenerate_qrels()
    if counts != EXPECTED:
        print(f"QRELS COUNT MISMATCH: {counts} != {EXPECTED} — aborting", flush=True)
        return 1

    for topics_name in ("topics-cds2015-e0.xml", "topics-cds2016-e0.xml"):
        shutil.copyfile(SAMPLE_TOPICS / topics_name, ARTIFACTS / topics_name)

    # keep the surviving lost-run metrics for comparison before overwriting
    saved_old: dict[str, dict] = {}
    for name in ("cds2015", "cds2016"):
        old = ARTIFACTS / f"{name}-match-any" / "metrics.json"
        if old.is_file():
            saved_old[name] = json.loads(old.read_text(encoding="utf-8"))

    database = str(SnapshotStore(STORE).active_path())
    evaluations = (
        ("cds2015", "topics-cds2015-e0.xml", "qrels-cds2015-fulljudged.txt"),
        ("cds2016", "topics-cds2016-e0.xml", "qrels-cds2016-fulljudged.txt"),
    )
    # lost-run naming: match-all = strict AND (frozen baseline), match-any = OR (E1 relaxed)
    for name, topics_file, qrels_file in evaluations:
        topics = eval_harness.load_cds_topics(ARTIFACTS / topics_file)
        for mode, match_mode in (("all", "and"), ("any", "or")):
            out = ARTIFACTS / f"{name}-match-{mode}"
            out.mkdir(parents=True, exist_ok=True)
            run_name = f"spark-lexical-fulljudged-{name}-{mode}"
            # summary-only queries: the lost run used --query-fields summary, and the
            # E0 topic selection bounds summary to <=64 tokens (default topic_query
            # joins description too, which breaks the 64-token fail-closed bound)
            rankings = {
                topic["number"]: [
                    str(hit["pmid"])
                    for hit in search(database, eval_harness.topic_query(topic, fields=("summary",)), 100, match_mode=match_mode)
                ]
                for topic in topics
            }
            runfile = eval_harness.write_trec_runfile(out / "runfile.trec", run_name, rankings)
            qrels_path = ARTIFACTS / qrels_file
            trec_qrels = eval_harness.load_trec_qrels(qrels_path)
            metrics = eval_harness.evaluate_trec_run(rankings, trec_qrels)
            crosscheck = eval_harness.crosscheck_with_ir_measures(rankings, trec_qrels)
            if crosscheck is not None:
                metrics["ir_measures_crosscheck"] = crosscheck
            total_results = sum(len(v) for v in rankings.values())
            extra = {
                "kind": "evaluation-freeze",
                "run_name": run_name,
                "metrics_summary": {k: v for k, v in metrics.items() if not isinstance(v, dict)},
                "resumed_from_surviving_store": "gen-000024 (24/24 ingest files, 46336 docs)",
                "query_fields": "summary only (lost run used --query-fields summary; E0 selection bounds summary <=64 tokens)",
            }
            if total_results == 0:
                # the CLI fails closed on an empty runfile; the harness-level zeros
                # below ARE the honest measurement, made explicit in the manifest
                extra["zero_result_arm"] = {
                    "ranked_results_total": 0,
                    "note": (
                        "strict AND matched no document for any topic on the full pool "
                        "(consistent with the committed diagnosis: narrative summaries "
                        "conjoin too many rare tokens); metrics are 0 by definition"
                    ),
                }
            eval_harness.write_json(out / "metrics.json", metrics)
            eval_harness.write_json(
                out / "freeze_manifest.json",
                eval_harness.freeze_evaluation_manifest(
                    {"qrels": qrels_path, "runfile": runfile}, extra=extra
                ),
            )
            print(
                f"{name}/{mode}: "
                + ", ".join(f"{k}={round(v, 4)}" for k, v in metrics.items() if isinstance(v, float))
                + f" | results={total_results}"
                + f" | crosscheck match: {metrics.get('ir_measures_crosscheck', {}).get('match')}",
                flush=True,
            )

    # latency per arm, timed per topic after one warmup call (startup excluded)
    latency: dict[str, object] = {}
    for name, topics_file, _qrels_file in evaluations:
        topics = eval_harness.load_cds_topics(ARTIFACTS / topics_file)
        search(database, eval_harness.topic_query(topics[0], fields=("summary",)), 1)  # warmup, untimed
        arm: dict[str, object] = {}
        for match_mode in ("and", "or"):
            times = []
            for topic in topics:
                start = time.perf_counter()
                search(database, eval_harness.topic_query(topic, fields=("summary",)), 100, match_mode=match_mode)
                times.append((time.perf_counter() - start) * 1000.0)
            times.sort()
            arm[match_mode] = {
                "queries": len(times),
                "p50_ms": round(statistics.median(times), 2),
                "p95_ms": round(times[int(0.95 * len(times)) - 1], 2),
                "max_ms": round(times[-1], 2),
            }
        latency[name] = arm
    (ARTIFACTS / "latency.json").write_text(
        json.dumps({
            "latency": latency,
            "docs": 46336,
            "resumed_from": "gen-000024 (surviving store; 24/24 ingest files)",
        }, indent=2) + "\n",
        encoding="utf-8",
    )
    print("latency: " + json.dumps(latency), flush=True)

    for name, old in saved_old.items():
        fresh = json.loads((ARTIFACTS / f"{name}-match-any" / "metrics.json").read_text(encoding="utf-8"))
        deltas = {
            k: round(fresh[k] - old[k], 4)
            for k in old
            if isinstance(old.get(k), float) and k in fresh
        }
        print(f"delta {name}/any (fresh-current vs lost-run): {deltas}", flush=True)
    print("AC-2.2 resume evaluation complete", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

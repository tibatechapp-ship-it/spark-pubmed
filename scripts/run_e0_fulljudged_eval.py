"""Run AC-2.2 evaluations over the FULL-JUDGED corpus (46k real records).

Ingests e0-build/corpus-fulljudged/ingest/pubmed97n*.xml.gz through the
coordinator in-process (one store), then runs the four CLI evaluations
(2015/2016 x match all/any) plus latency measurement, all committed into
docs/e0/results/e0-fulljudged-2026-12-26/.
"""
from __future__ import annotations

import json
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, "/home/z/my-project/scripts")
sys.path.insert(0, "/home/z/my-project/spark-pubmed/src")

from e0_common import ARTIFACTS_DIR, BUILD  # noqa: E402
from spark.snapshot_manager import SnapshotStore  # noqa: E402
from spark.update_coordinator import run_ingestion  # noqa: E402
from spark.retrieval import search  # noqa: E402
from spark import eval_harness  # noqa: E402

REPO = BUILD.parent / "spark-pubmed"
ARTIFACTS = REPO / "docs/e0/results/e0-fulljudged-2026-12-26"
INGEST = BUILD / "corpus-fulljudged/ingest"
STORE = BUILD / "fulljudged-store"
SAMPLE_DIR = REPO / "docs/e0/results/e0-sample-2026-12-26"


def main() -> int:
    ARTIFACTS.mkdir(parents=True, exist_ok=True)
    for topics_name in ("topics-cds2015-e0.xml", "topics-cds2016-e0.xml"):
        shutil.copyfile(SAMPLE_DIR / topics_name, ARTIFACTS / topics_name)

    if STORE.exists():
        shutil.rmtree(STORE)
    store = SnapshotStore(STORE)
    files = sorted(INGEST.glob("pubmed97n*.xml.gz"))
    print(f"ingesting {len(files)} files ({sum(f.stat().st_size for f in files)} bytes gz)", flush=True)
    ingest_times: list[float] = []
    for index, file in enumerate(files, start=1):
        start = time.perf_counter()
        result = run_ingestion(store, [file])
        ingest_times.append(time.perf_counter() - start)
        if not result.validation.ok:
            print(f"run {index}: GATE FAILED — aborting", flush=True)
            return 1
    docs = result.docs_count
    print(
        f"ingest complete: {docs} docs in {sum(ingest_times):.1f}s "
        f"(last gen {result.generation})",
        flush=True,
    )

    evaluations = [
        ("cds2015", "topics-cds2015-e0.xml", "qrels-cds2015-fulljudged.txt"),
        ("cds2016", "topics-cds2016-e0.xml", "qrels-cds2016-fulljudged.txt"),
    ]
    for name, topics_file, qrels_file in evaluations:
        for mode in ("all", "any"):
            out = ARTIFACTS / f"{name}-match-{mode}"
            command = [
                sys.executable, "-m", "spark.cli", "evaluate-trec",
                "--db", str(STORE),
                "--topics", str(ARTIFACTS / topics_file),
                "--qrels", str(ARTIFACTS / qrels_file),
                "--limit", "100",
                "--query-fields", "summary",
                "--match-mode", mode,
                "--run-name", f"spark-lexical-fulljudged-{name}-{mode}",
                "--output-dir", str(out),
            ]
            finished = subprocess.run(command, cwd=REPO, capture_output=True, text=True)
            if finished.returncode != 0:
                print(f"EVAL FAILED {name}/{mode}: {finished.stderr[:400]}", flush=True)
                return 1
            payload = json.loads(finished.stdout)
            print(
                f"{name}/{mode}: " + ", ".join(
                    f"{k}={round(v, 4)}" for k, v in payload.items() if isinstance(v, float)
                )
                + f" | crosscheck match: {payload.get('ir_measures_crosscheck', {}).get('match')}",
                flush=True,
            )

    database = str(store.active_path())
    latency = {}
    for name, topics_file in (("cds2015", "topics-cds2015-e0.xml"), ("cds2016", "topics-cds2016-e0.xml")):
        topics = eval_harness.load_cds_topics(ARTIFACTS / topics_file)
        times = []
        for topic in topics:
            start = time.perf_counter()
            search(database, topic.get("summary", ""), 100, match="any")
            times.append((time.perf_counter() - start) * 1000.0)
        times.sort()
        latency[name] = {
            "queries": len(times),
            "p50_ms": round(statistics.median(times), 2),
            "p95_ms": round(times[int(0.95 * len(times)) - 1], 2),
            "max_ms": round(times[-1], 2),
        }
    (ARTIFACTS / "latency.json").write_text(
        json.dumps({"latency": latency, "docs": docs, "ingest_seconds": round(sum(ingest_times), 1)}, indent=2) + "\n",
        encoding="utf-8",
    )
    print("latency: " + json.dumps(latency), flush=True)
    print("AC-2.2 evaluation run complete", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

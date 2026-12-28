"""Ingest the fetched full-judged corpus through SPARK's official path."""
from __future__ import annotations

import sys
import time
from pathlib import Path

REPO = Path("/home/z/my-project/spark-pubmed")
sys.path.insert(0, str(REPO / "src"))

from spark.ingest import ingest_file  # noqa: E402

INGEST = Path("/home/z/my-project/e0-build/corpus-fulljudged/ingest")
DATABASE = Path("/home/z/my-project/e0-build/store-judged/spark.sqlite3")


def main() -> int:
    DATABASE.parent.mkdir(parents=True, exist_ok=True)
    files = sorted(INGEST.glob("pubmed97n*.xml.gz"))
    print(f"ingesting {len(files)} files into {DATABASE}", flush=True)
    started = time.perf_counter()
    total = 0
    for index, file in enumerate(files, start=1):
        counts = ingest_file(file, DATABASE)
        total += counts.get("imported", 0)
        if index % 4 == 0 or index == len(files):
            rate = total / max(time.perf_counter() - started, 1e-9)
            print(f"  {index}/{len(files)} files, imported={total} ({rate:.0f} rec/s)", flush=True)
    print(f"DONE imported={total} elapsed={time.perf_counter() - started:.1f}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

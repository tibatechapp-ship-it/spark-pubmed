"""Build the segment index over the ingested full-judged corpus."""
from __future__ import annotations

import sys
import time
from pathlib import Path

REPO = Path("/home/z/my-project/spark-pubmed")
sys.path.insert(0, str(REPO / "src"))

from spark.segment_index import build_segment_index  # noqa: E402

DATABASE = Path("/home/z/my-project/e0-build/store-judged/spark.sqlite3")
OUTPUT = Path("/home/z/my-project/e0-build/segment-index")


def main() -> int:
    started = time.perf_counter()
    manifest = build_segment_index(DATABASE, OUTPUT, segment_docs=8000)
    elapsed = time.perf_counter() - started
    size = sum(p.stat().st_size for p in OUTPUT.rglob("*") if p.is_file())
    print(f"built in {elapsed:.1f}s")
    print(f"docs={manifest['docs_count']} segments={manifest['segment_count']} "
          f"total_tokens={manifest['total_tokens']} avgdl={manifest['avgdl']:.2f}")
    print(f"on-disk size={size/1e6:.1f} MB")
    for entry in manifest["segments"]:
        print(f"  {entry['name']}: docs={entry['docs']} terms={entry['terms']} "
              f"postings={entry['postings']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

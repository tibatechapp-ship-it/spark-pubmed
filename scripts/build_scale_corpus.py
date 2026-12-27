"""Generate the 1M-record SYNTHETIC scale corpus for the FTS5-vs-Tantivy gate.

Honesty label: this corpus is synthetic and exists solely to measure engine
scale behaviour (build time, RAM, index size, query latency). It carries NO
relevance signal — the nDCG comparison in the benchmark embeds the real
judged documents (46,375 records from the full-judged E0 pool) among the
synthetic distractors, so relevance comes only from real records.

Deterministic: seeded RNG per file; vocabulary sampled Zipf-style from the
token frequencies of the real e0-sample store; synthetic PMIDs occupy the
9xxxxxxx range, disjoint from real PMIDs.

Output: e0-build/corpus-scale/ingest/pubmed98n0001..0010.xml.gz (10 x 100k).
"""
from __future__ import annotations

import gzip
import json
import re
import sqlite3
import sys
import xml.sax.saxutils as saxutils
from pathlib import Path

BUILD = Path("/home/z/my-project/e0-build")
OUT = BUILD / "corpus-scale/ingest"
SAMPLE_DB = BUILD / "sample-store/snapshots/gen-000028/spark.sqlite3"
FILES = 10
DOCS_PER_FILE = 100_000
SEED = 98_1226
TOKEN_RE = re.compile(r"[A-Za-z][A-Za-z\-]{2,}")


def build_vocabulary() -> list[str]:
    """Top tokens (descending frequency) from the real sample corpus."""
    connection = sqlite3.connect(f"file:{SAMPLE_DB}?mode=ro", uri=True)
    counts: dict[str, int] = {}
    for (title, abstract) in connection.execute("SELECT title, abstract FROM docs"):
        for token in TOKEN_RE.findall(f"{title} {abstract}"):
            token = token.casefold()
            counts[token] = counts.get(token, 0) + 1
    connection.close()
    vocabulary = [t for t, _ in sorted(counts.items(), key=lambda kv: -kv[1])][:30000]
    return vocabulary


def token_stream(rng, vocabulary: list[str], count: int) -> list[str]:
    """Zipf-ish sampling in O(1) per token (exponential rank distribution)."""
    import math

    size = len(vocabulary)
    out = []
    for _ in range(count):
        rank = int(-math.log(max(rng.random(), 1e-12)) * 900)
        out.append(vocabulary[rank % size])
    return out


def make_document(rng, vocabulary: list[str], pmid: int) -> str:
    title = " ".join(token_stream(rng, vocabulary, rng.randint(6, 12)))
    abstract_tokens = token_stream(rng, vocabulary, rng.randint(60, 140))
    abstract = ". ".join(
        " ".join(abstract_tokens[i : i + 14])
        for i in range(0, len(abstract_tokens), 14)
    ) + "."
    return (
        "  <PubmedArticle><MedlineCitation>"
        f"<PMID>{pmid}</PMID>"
        "<Article>"
        f"<ArticleTitle>{saxutils.escape(title)}</ArticleTitle>"
        f"<Abstract><AbstractText>{saxutils.escape(abstract)}</AbstractText></Abstract>"
        "</Article></MedlineCitation>"
        "<PubmedData><ArticleIdList>"
        f'<ArticleId IdType="pmc">PMC{pmid}</ArticleId>'
        "</ArticleIdList></PubmedData>"
        "</PubmedArticle>"
    )


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    vocabulary = build_vocabulary()
    print(f"vocabulary size: {len(vocabulary)}", flush=True)
    summary = {"files": [], "vocabulary": len(vocabulary), "docs_total": FILES * DOCS_PER_FILE}
    for file_index in range(1, FILES + 1):
        rng = __import__("random").Random(SEED + file_index)
        target = OUT / f"pubmed98n{file_index:04d}.xml.gz"
        base_pmid = 90_000_000 + (file_index - 1) * DOCS_PER_FILE
        chunk: list[str] = []
        written = 0
        with gzip.open(target, "wt", encoding="utf-8", compresslevel=6) as stream:
            stream.write('<?xml version="1.0" encoding="UTF-8"?>\n<PubmedArticleSet>\n')
            for doc_index in range(DOCS_PER_FILE):
                chunk.append(make_document(rng, vocabulary, base_pmid + doc_index))
                if len(chunk) >= 2000:
                    stream.write("\n".join(chunk) + "\n")
                    written += len(chunk)
                    chunk = []
            if chunk:
                stream.write("\n".join(chunk) + "\n")
                written += len(chunk)
            stream.write("</PubmedArticleSet>\n")
        summary["files"].append({"file": target.name, "docs": written, "bytes": target.stat().st_size})
        print(f"{target.name}: {written} docs, {target.stat().st_size} bytes", flush=True)
    (BUILD / "corpus-scale-report.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("scale corpus generation complete", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Build a FAISS vector generation bound to a SPARK index's corpus identity.

Encodes every indexed record (title + abstract) with a locally staged
Sentence-Transformers model, builds the exact-cosine FAISS baseline and saves
it as an immutable generation whose manifest records
``corpus_sha256 = spark.hybrid.lexical_corpus_identity(db)``. The unified
hybrid path (``spark search --vector-index``) refuses any generation whose
corpus identity differs from the database it is queried against, so vectors
can never silently mix with an unrelated text index.

No network access: the model must be staged locally and is loaded with
``local_files_only=True`` and ``trust_remote_code=False``.

Usage:
    python scripts/build_vector_channel.py \
        --db out/spark.db \
        --model-path models/biomedical-encoder \
        --output out/vectors.faiss \
        [--batch-size 64]
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from spark.hybrid import lexical_corpus_identity  # noqa: E402
from spark.semantic import encode_texts  # noqa: E402
from spark.vector_index import FaissCosineIndex  # noqa: E402

MAX_ENCODE_DOCS = 5_000_000


def load_records(database: str) -> list[tuple[str, str]]:
    import sqlite3

    connection = sqlite3.connect(f"file:{Path(database).resolve()}?mode=ro", uri=True)
    try:
        rows = connection.execute(
            "SELECT pmid, title, abstract FROM docs ORDER BY pmid"
        ).fetchall()
    finally:
        connection.close()
    if not rows:
        raise SystemExit("the index database contains no documents")
    if len(rows) > MAX_ENCODE_DOCS:
        raise SystemExit(f"corpus exceeds the bounded builder limit of {MAX_ENCODE_DOCS}")
    return [(str(pmid), f"{title} {abstract}".strip()) for pmid, title, abstract in rows]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", required=True, help="SPARK SQLite index database")
    parser.add_argument("--model-path", required=True, help="locally staged embedding model")
    parser.add_argument("--output", required=True, help="output path, e.g. out/vectors.faiss")
    parser.add_argument("--batch-size", type=int, default=64)
    args = parser.parse_args()

    corpus_sha256 = lexical_corpus_identity(args.db)
    records = load_records(args.db)
    print(f"corpus identity: {corpus_sha256}", file=sys.stderr)
    print(f"documents to encode: {len(records)}", file=sys.stderr)

    pmids = [pmid for pmid, _text in records]
    vectors = []
    for start in range(0, len(records), args.batch_size):
        batch = [text for _pmid, text in records[start : start + args.batch_size]]
        vectors.extend(
            encode_texts(args.model_path, batch, batch_size=args.batch_size)
        )

    if any(not text.strip() for _pmid, text in records):
        empty = [pmid for pmid, text in records if not text.strip()]
        print(
            f"note: {len(empty)} records have no text; they are encoded as "
            "empty documents and will rank low in the vector channel",
            file=sys.stderr,
        )

    index = FaissCosineIndex.build(vectors, pmids)
    index.save(
        args.output,
        embedding_model=str(Path(args.model_path).resolve()),
        corpus_sha256=corpus_sha256,
    )
    print(
        json.dumps(
            {
                "output": str(args.output),
                "documents": len(records),
                "corpus_sha256": corpus_sha256,
                "embedding_model": str(Path(args.model_path).resolve()),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()

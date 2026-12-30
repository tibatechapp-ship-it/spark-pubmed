"""Unified hybrid retrieval path: lexical FTS5 plus an optional dense-vector
channel, fused with weighted reciprocal-rank fusion and optionally reranked by
a bounded local cross-encoder.

This module is the end-to-end wiring that ``spark.retrieval.reciprocal_rank_fusion``
previously lacked: channels are invoked through one ``hybrid_search`` entry
point, fused under a deterministic ordering, and every result carries the
per-channel rank trace needed to audit the fused ordering.

Discipline (2026-12-30 review, priority 1): this wiring composes already
implemented, already measured components. It introduces NO new relevance
model and makes NO quality claim. A measured evaluation on independent data
remains the only gate for any retrieval-quality statement.

Integrity: the vector channel is bound to the lexical corpus by SHA-256. A
vector generation saved with a ``corpus_sha256`` that differs from
:func:`lexical_corpus_identity` of the query database can never be loaded
through :func:`load_vector_channel`, so vectors built over other corpus bytes
can never silently mix with an unrelated text index.

Bounds: the fusion window is capped at ``MAX_CANDIDATE_DEPTH`` candidates per
channel, so ``hybrid_search`` never returns more than that many results even
when ``limit`` is larger. Exhaustive sweeps for measurement belong to the
evaluation scripts, not to this interactive path.
"""
from __future__ import annotations

import hashlib
import sqlite3
from collections.abc import Callable
from pathlib import Path
from typing import Any, Protocol, cast

from spark.config import load_settings
from spark.provenance import read_only_uri
from spark.retrieval import explain_fusion, fetch_document
from spark.retrieval import search as lexical_search

# Bounded per-channel candidate depth: the fusion window stays finite even for
# pathological configurations, mirroring the bounded-candidate discipline of
# the rerank adapter (200 passages per call).
MAX_CANDIDATE_DEPTH = 200
MAX_FUSION_K = 1000


class VectorChannelProtocol(Protocol):
    """Minimal contract a vector channel must satisfy for the fusion path."""

    def __len__(self) -> int:
        """Number of identifiers the channel can return."""
        ...

    def search(
        self, query_vector: Any, *, limit: int
    ) -> list[tuple[str, float]]:
        """Return ``limit`` (identifier, similarity) pairs, best first."""
        ...


EmbedQuery = Callable[[str], Any]
Reranker = Callable[..., list[dict[str, Any]]]


def lexical_corpus_identity(database: str | Path) -> str:
    """Deterministic SHA-256 identity of the indexed corpus.

    Hashes the ordered ``pmid``/``content_sha256`` stream of the database, so
    two indexes over identical record bytes share one identity while any
    content change, deletion or addition changes it. This is the value the
    vector generation must have been built over; it is what
    :func:`load_vector_channel` enforces.

    Databases without the ``content_sha256`` column (pre-provenance layouts)
    fail closed: an unhashable corpus cannot be safely bound to vectors.
    """
    if not Path(database).is_file():
        raise ValueError(
            "index database is missing or uninitialized; run 'spark ingest' first"
        )
    connection = sqlite3.connect(read_only_uri(database), uri=True)
    try:
        try:
            rows = connection.execute(
                "SELECT pmid, content_sha256 FROM docs ORDER BY pmid"
            )
            digest = hashlib.sha256()
            for pmid, content_sha256 in rows:
                if content_sha256 is None:
                    raise ValueError(
                        "record has no content_sha256; cannot compute the corpus identity"
                    )
                digest.update(f"{pmid}\t{content_sha256}\n".encode())
        except sqlite3.OperationalError as exc:
            raise ValueError(
                "index database is missing or uninitialized; run 'spark ingest' first"
            ) from exc
        return digest.hexdigest()
    finally:
        connection.close()


def load_vector_channel(
    index_path: str | Path,
    database: str | Path,
    *,
    expect_corpus_sha256: str | None = None,
) -> Any:
    """Load the active FAISS generation and bind it to the lexical corpus.

    Without ``expect_corpus_sha256`` the lexical corpus identity of
    ``database`` is computed and enforced, so a vector generation built over
    different corpus bytes fails closed. Pass the identity explicitly to bind
    against a known value instead.
    """
    from spark.vector_index import FaissCosineIndex

    identity = (
        expect_corpus_sha256
        if expect_corpus_sha256 is not None
        else lexical_corpus_identity(database)
    )
    return FaissCosineIndex.load(index_path, expect_corpus_sha256=identity)


def _validate_candidate_depth(candidate_depth: int | None, limit: int) -> int:
    if candidate_depth is None:
        # The default depth scales with the requested results but is clamped
        # to the bounded fusion window, so a default-limit run never fails
        # only because the scaled depth exceeded the cap.
        return min(MAX_CANDIDATE_DEPTH, max(4 * limit, limit))
    depth = candidate_depth
    if not isinstance(depth, int) or isinstance(depth, bool):
        raise ValueError("candidate_depth must be an integer")
    if depth < limit:
        raise ValueError("candidate_depth must be at least limit")
    if depth > MAX_CANDIDATE_DEPTH:
        raise ValueError(
            f"candidate_depth must not exceed {MAX_CANDIDATE_DEPTH}"
        )
    return depth


def _validate_fusion_k(fusion_k: int) -> int:
    if (
        not isinstance(fusion_k, int)
        or isinstance(fusion_k, bool)
        or not 1 <= fusion_k <= MAX_FUSION_K
    ):
        raise ValueError(f"fusion_k must be an integer between 1 and {MAX_FUSION_K}")
    return fusion_k


def _validate_rerank_top_k(rerank_top_k: int | None, limit: int) -> int:
    top_k = rerank_top_k if rerank_top_k is not None else limit
    if not isinstance(top_k, int) or isinstance(top_k, bool):
        raise ValueError("rerank_top_k must be an integer")
    if not 1 <= top_k <= limit:
        raise ValueError("rerank_top_k must be between 1 and limit")
    return top_k


def hybrid_search(
    database: str | Path,
    query: str,
    limit: int = 100,
    *,
    match_mode: str | None = None,
    vector_channel: VectorChannelProtocol | None = None,
    embed_query: EmbedQuery | None = None,
    fusion_weights: dict[str, float] | None = None,
    fusion_k: int = 60,
    candidate_depth: int | None = None,
    reranker: Reranker | None = None,
    rerank_top_k: int | None = None,
) -> dict[str, Any]:
    """Run the unified hybrid retrieval path and return an auditable result.

    The lexical channel always runs (FTS5 via :func:`spark.retrieval.search`);
    when ``vector_channel`` and ``embed_query`` are provided the dense channel
    runs against the query embedding and both channel rankings are fused with
    the weighted RRF of :func:`spark.retrieval.explain_fusion`. ``reranker``
    optionally reorders the fused top window through a callable with the
    :func:`spark.rerank.rerank` contract
    (``reranker(query, passages, top_k=...) -> [{"index": int, "score": float}]``).

    With no ``vector_channel`` the call degrades to the same lexical ordering
    inside the unified result shape — the path is always this function, only
    the active channels differ.

    Every failure mode fails closed: an embedding callable without a channel
    (or the reverse), invalid weights, unknown fusion constants and out-of-
    bounds depths raise before any channel runs; vector hits that reference
    PMIDs absent from the text index are dropped and counted, never invented.
    Identifiers whose fused score is zero — present only in channels whose
    weight is zero — are not returned as results.
    """
    settings = load_settings()
    if not 1 <= limit <= settings.max_search_limit:
        raise ValueError(f"limit must be between 1 and {settings.max_search_limit}")
    if (vector_channel is None) != (embed_query is None):
        raise ValueError(
            "a hybrid run needs both vector_channel and embed_query; "
            "lexical-only runs need neither"
        )
    depth = _validate_candidate_depth(candidate_depth, limit)
    _validate_fusion_k(fusion_k)
    _validate_rerank_top_k(rerank_top_k, limit)

    lexical_rows = lexical_search(
        database, query, min(depth, settings.max_search_limit), match_mode=match_mode
    )
    lexical_by_pmid = {str(row["pmid"]): dict(row) for row in lexical_rows}

    channels: dict[str, list[str]] = {"lexical": list(lexical_by_pmid)}
    unresolved_vector_hits = 0
    if vector_channel is not None and embed_query is not None:
        channel_size = len(vector_channel)
        if channel_size < 0:
            raise ValueError("vector channel size must be non-negative")
        vector_depth = min(depth, channel_size)
        if vector_depth > 0:
            query_vector = embed_query(query)
            vector_hits = vector_channel.search(query_vector, limit=vector_depth)
            channels["vector"] = [pmid for pmid, _score in vector_hits]
        else:
            channels["vector"] = []

    weights = (
        fusion_weights
        if fusion_weights is not None
        else {name: 1.0 for name in channels}
    )
    trace = explain_fusion(channels, k=fusion_k, weights=weights)

    # Identifiers whose only channel presence carries zero weight have no
    # positive contribution to their fused score; returning them would present
    # non-retrieved records as results. They are dropped here, before result
    # assembly, while the full trace still reports every channel member.
    trace = [item for item in trace if cast(float, item["score"]) > 0.0]

    results: list[dict[str, Any]] = []
    for item in trace[:limit]:
        pmid = str(item["pmid"])
        source = lexical_by_pmid.get(pmid)
        if source is None:
            document = fetch_document(database, pmid)
            if document is None:
                # The vector channel referenced a record that is not in the
                # text index; the hit is dropped and counted, never invented.
                unresolved_vector_hits += 1
                continue
            source = {
                "pmid": document["pmid"],
                "title": document["title"],
                "abstract": document["abstract"],
                "doi": document["doi"],
                "pmcid": document["pmcid"],
                "editorial_status": document["editorial"]["status"],
            }
        row = dict(source)
        row["fused_score"] = cast(float, item["score"])
        row["fusion_trace"] = item["channels"]
        results.append(row)

    rerank_applied = False
    if reranker is not None and results:
        top_k = _validate_rerank_top_k(rerank_top_k, limit)
        results = _apply_reranker(query, results, reranker, top_k)
        rerank_applied = True

    return {
        "query": query,
        "limit": limit,
        "match_mode": match_mode if match_mode is not None else "or",
        "channels": channels,
        "results": results,
        "fusion_trace": trace[:limit],
        "fusion_k": fusion_k,
        "fusion_weights": weights,
        "candidate_depth": depth,
        "rerank_applied": rerank_applied,
        "unresolved_vector_hits": unresolved_vector_hits,
    }


def _apply_reranker(
    query: str,
    results: list[dict[str, Any]],
    reranker: Reranker,
    top_k: int,
) -> list[dict[str, Any]]:
    """Reorder the fused top window with the bounded reranker contract.

    Passages are ``title`` plus ``abstract`` text. Records whose text is empty
    are excluded from reranking (the rerank adapter fails closed on empty
    passages) and keep their fused position. The reranked window is placed
    first in reranker order; everything beyond the window keeps the fused
    ordering, and every reranked row carries its rerank score.
    """
    rerankable: list[tuple[int, str]] = []
    for index, row in enumerate(results):
        passage = " ".join(
            part
            for part in (str(row.get("title", "")), str(row.get("abstract", "")))
            if part
        ).strip()
        if passage:
            rerankable.append((index, passage))
    if not rerankable:
        return results
    window_size = min(top_k, len(rerankable))
    window = rerankable[:window_size]
    scored = reranker(
        query, [passage for _index, passage in window], top_k=window_size
    )
    ordered: list[dict[str, Any]] = []
    reranked_indexes: set[int] = set()
    for entry in scored:
        index = window[int(entry["index"])][0]
        reranked_indexes.add(index)
        row = dict(results[index])
        row["rerank_score"] = float(entry["score"])
        ordered.append(row)
    ordered.extend(
        row for index, row in enumerate(results) if index not in reranked_indexes
    )
    return ordered


__all__ = [
    "MAX_CANDIDATE_DEPTH",
    "MAX_FUSION_K",
    "hybrid_search",
    "lexical_corpus_identity",
    "load_vector_channel",
]

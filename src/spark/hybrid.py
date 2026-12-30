"""Unified hybrid retrieval path: lexical, dense-vector, weighted RRF, bounded rerank.

This module is the end-to-end wiring that ``spark.retrieval.reciprocal_rank_fusion``
previously lacked: every channel is invoked through one ``hybrid_search`` entry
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

Channel names are self-describing so the audit trail shows which engine ran:

- ``lexical_fts5``       SQLite FTS5 via :func:`spark.retrieval.search`
                         (also used when ``mesh_expand`` requests exact MeSH
                         expansion; :mod:`spark.retrieval` builds it internally).
- ``lexical_fts5_mesh``  raw FTS5 over a pre-expanded MeSH phrase/descendant
                         expression produced by
                         :func:`spark.mesh.expand_mesh_query`.
- ``lexical_segment``    the grouped mmap segment index via
                         :class:`spark.segment_index.SegmentIndex`.
- ``dense_vector``       the optional dense channel (protocol object, injected
                         callable, or ``vector_index`` + ``embed_model`` files).

The unified signature merges the two earlier wire-ups (the audited core and
the offline pipeline surface): the low-level style injects ``vector_channel``
plus ``embed_query``; the high-level styles inject either a ready
``vector_searcher`` callable or the ``vector_index``/``embed_model`` file pair.
Exactly one style may be active; ambiguous combinations fail closed before any
channel runs. ``reranker`` accepts either a callable with the
:func:`spark.rerank.rerank` contract or a locally staged ``rerank_model`` path.
"""
from __future__ import annotations

import hashlib
import os
import sqlite3
from collections.abc import Callable
from contextlib import closing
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

LEXICAL_FTS5 = "lexical_fts5"
LEXICAL_FTS5_MESH = "lexical_fts5_mesh"
LEXICAL_SEGMENT = "lexical_segment"
DENSE_VECTOR = "dense_vector"

__all__ = [
    "DENSE_VECTOR",
    "LEXICAL_FTS5",
    "LEXICAL_FTS5_MESH",
    "LEXICAL_SEGMENT",
    "MAX_CANDIDATE_DEPTH",
    "MAX_FUSION_K",
    "corpus_identity",
    "hybrid_search",
    "lexical_corpus_identity",
    "load_vector_channel",
]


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
VectorSearcher = Callable[[str, int], list[tuple[str, float]]]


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


_CORPUS_IDENTITY_CACHE: dict[tuple[str, int, int], str] = {}


def corpus_identity(database: str | Path) -> str:
    """Cached :func:`lexical_corpus_identity`, keyed on the database version.

    Binding checks run per query while the underlying identity is a full
    ordered scan of ``docs``; the scan is therefore paid once per database
    version per process. The cache key is the resolved path plus the file's
    ``st_size`` and ``st_mtime_ns``, so any byte change to the database
    produces a new key and a stale identity is never served. A missing or
    uninitialized database is not cached — it always raises the documented
    :func:`lexical_corpus_identity` error.
    """
    path = Path(database)
    if not path.is_file():
        return lexical_corpus_identity(database)
    stat = path.stat()
    key = (os.path.realpath(path), stat.st_size, stat.st_mtime_ns)
    identity = _CORPUS_IDENTITY_CACHE.get(key)
    if identity is None:
        identity = lexical_corpus_identity(database)
        _CORPUS_IDENTITY_CACHE[key] = identity
    return identity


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


def _default_vector_searcher(
    vector_index_path: str | Path,
    embed_model_path: str | Path,
    *,
    device: str = "cpu",
    expect_embedding_model: str | None = None,
    expect_corpus_sha256: str | None = None,
) -> VectorSearcher:
    """Build a dense-channel callable from locally staged index + model files.

    The FAISS generation is loaded through :meth:`FaissCosineIndex.load`, which
    fails closed unless the on-disk generation was built by
    ``expect_embedding_model`` over the corpus bytes identified by
    ``expect_corpus_sha256``.
    """
    from spark.semantic import encode_texts
    from spark.vector_index import FaissCosineIndex

    index = FaissCosineIndex.load(
        vector_index_path,
        expect_embedding_model=expect_embedding_model,
        expect_corpus_sha256=expect_corpus_sha256,
    )

    def _run(query: str, limit: int) -> list[tuple[str, float]]:
        vec = encode_texts(embed_model_path, [query], device=device)
        return index.search(vec[0], limit=limit)

    return _run


def _default_reranker(model_path: str | Path, *, device: str = "cpu") -> Reranker:
    """Wrap the local cross-encoder adapter into the reranker contract."""
    from spark.rerank import rerank as cross_encode_rerank

    def _run(query: str, passages: list[str], top_k: int) -> list[dict[str, Any]]:
        return cross_encode_rerank(
            model_path, query, passages, top_k=top_k, device=device
        )

    return _run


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


def _mesh_expression(
    database: Path,
    query: str,
    *,
    mesh_phrases: bool,
    mesh_descendants: bool,
) -> str:
    """Expand the query through MeSH phrases and/or tree-number descendants."""
    from spark.mesh import expand_mesh_query

    return expand_mesh_query(
        database,
        query,
        match_phrases=mesh_phrases,
        include_descendants=mesh_descendants,
    )


def _lexical_channel(
    database: Path,
    query: str,
    *,
    depth: int,
    match_mode: str | None,
    mesh_expand: bool,
    mesh_phrases: bool,
    mesh_descendants: bool,
) -> tuple[dict[str, list[str]], dict[str, dict[str, Any]] | None, str | None]:
    """Run the lexical channel and return (channels, row cache, expanded query).

    Exactly one lexical engine runs. When the FTS5 path runs, ``row cache``
    holds the fetched rows keyed by PMID so result hydration can reuse them
    without a second database read; the mesh-expression path returns ``None``
    and hydrates through :func:`fetch_document` instead.
    """
    expanded_query: str | None = None
    if mesh_phrases or mesh_descendants:
        expanded_query = _mesh_expression(
            database,
            query,
            mesh_phrases=mesh_phrases,
            mesh_descendants=mesh_descendants,
        )
    if expanded_query is not None:
        with closing(sqlite3.connect(read_only_uri(database), uri=True)) as conn:
            rows = conn.execute(
                """SELECT d.pmid FROM docs_fts
                JOIN docs AS d ON d.pmid = docs_fts.pmid
                WHERE docs_fts MATCH ?
                ORDER BY bm25(docs_fts), d.pmid
                LIMIT ?""",
                (expanded_query, depth),
            ).fetchall()
        return {LEXICAL_FTS5_MESH: [str(row[0]) for row in rows]}, None, expanded_query
    settings = load_settings()
    lex_rows = lexical_search(
        database,
        query,
        min(depth, settings.max_search_limit),
        match_mode=match_mode,
        mesh_expand=mesh_expand,
    )
    cache = {str(row["pmid"]): dict(row) for row in lex_rows}
    return {LEXICAL_FTS5: list(cache)}, cache, None


def hybrid_search(
    database: str | Path,
    query: str,
    limit: int = 100,
    *,
    match_mode: str | None = None,
    mesh_expand: bool = False,
    mesh_phrases: bool = False,
    mesh_descendants: bool = False,
    segment_index: str | Path | None = None,
    vector_channel: VectorChannelProtocol | None = None,
    embed_query: EmbedQuery | None = None,
    vector_searcher: VectorSearcher | None = None,
    vector_index: str | Path | None = None,
    embed_model: str | Path | None = None,
    expect_embedding_model: str | None = None,
    expect_corpus_sha256: str | None = None,
    fusion_weights: dict[str, float] | None = None,
    fusion_k: int = 60,
    candidate_depth: int | None = None,
    reranker: Reranker | None = None,
    rerank_model: str | Path | None = None,
    rerank_top_k: int | None = None,
    device: str = "cpu",
) -> dict[str, Any]:
    """Run the unified hybrid retrieval path and return an auditable result.

    The lexical channel always runs; when a dense channel is provided (in
    exactly one of the three supported styles) both channel rankings are fused
    with the weighted RRF of :func:`spark.retrieval.explain_fusion`.
    ``reranker`` (callable) or ``rerank_model`` (local directory) optionally
    reorders the fused top window through the bounded
    :func:`spark.rerank.rerank` contract
    (``reranker(query, passages, top_k=...) -> [{"index": int, "score": float}]``).

    With no dense channel the call degrades to the same lexical ordering
    inside the unified result shape — the path is always this function, only
    the active channels differ.

    Every failure mode fails closed: ambiguous channel styles, an embedding
    callable without a channel (or the reverse), invalid weights, unknown
    fusion constants and out-of-bounds depths raise before any channel runs;
    vector hits that reference PMIDs absent from the text index are dropped
    and counted, never invented. Identifiers whose fused score is zero —
    present only in channels whose weight is zero — are not returned as
    results.

    Corpus binding (2026-12-30 review, P0-1): when ``segment_index`` or the
    file-based dense style runs, the database corpus identity is computed and
    enforced against the channel's recorded identity — a segment index built
    over different corpus bytes is refused before it can rank, exactly like
    the vector generation. The enforced identity is returned in the result as
    ``corpus_binding`` (``None`` when no binding was enforced).
    """
    settings = load_settings()
    cleaned = query.strip() if isinstance(query, str) else ""
    if not cleaned:
        raise ValueError("query must not be empty")
    if (
        not isinstance(limit, int)
        or isinstance(limit, bool)
        or not 1 <= limit <= settings.max_search_limit
    ):
        raise ValueError(f"limit must be between 1 and {settings.max_search_limit}")
    if (vector_channel is None) != (embed_query is None):
        raise ValueError(
            "a hybrid run needs both vector_channel and embed_query; "
            "lexical-only runs need neither"
        )
    if vector_channel is not None and (
        vector_searcher is not None
        or vector_index is not None
        or embed_model is not None
    ):
        raise ValueError(
            "pass exactly one dense-channel style: vector_channel + embed_query, "
            "vector_searcher, or vector_index + embed_model"
        )
    if vector_searcher is not None and (
        vector_index is not None or embed_model is not None
    ):
        raise ValueError(
            "pass exactly one dense-channel style: vector_channel + embed_query, "
            "vector_searcher, or vector_index + embed_model"
        )
    if (vector_index is None) != (embed_model is None):
        raise ValueError("vector_index and embed_model must be supplied together")
    if reranker is not None and rerank_model is not None:
        raise ValueError("pass either reranker or rerank_model, not both")
    depth = _validate_candidate_depth(candidate_depth, limit)
    _validate_fusion_k(fusion_k)
    _validate_rerank_top_k(rerank_top_k, limit)

    db_path = Path(database)
    binding_identity: str | None = None
    if segment_index is not None or vector_index is not None:
        # One corpus identity binds every file-based channel to this exact
        # database; the cached scan is paid once per database version.
        binding_identity = corpus_identity(db_path)
    if (
        expect_corpus_sha256 is not None
        and binding_identity is not None
        and expect_corpus_sha256 != binding_identity
    ):
        raise ValueError(
            f"expect_corpus_sha256 {expect_corpus_sha256[:16]}... does not match "
            f"the database corpus identity {binding_identity[:16]}...; "
            "refusing the run (fail closed)"
        )
    channels: dict[str, list[str]] = {}
    lexical_cache: dict[str, dict[str, Any]] | None = None
    expanded_query: str | None = None
    if segment_index is not None:
        from spark.segment_index import SegmentIndex

        seg = SegmentIndex(segment_index, expect_corpus_sha256=binding_identity)
        try:
            seg_rows, _stats = seg.search_with_stats(
                cleaned, depth, match_mode=match_mode or "or"
            )
        finally:
            seg.close()
        channels[LEXICAL_SEGMENT] = [str(row["pmid"]) for row in seg_rows]
    else:
        channels, lexical_cache, expanded_query = _lexical_channel(
            db_path,
            cleaned,
            depth=depth,
            match_mode=match_mode,
            mesh_expand=mesh_expand,
            mesh_phrases=mesh_phrases,
            mesh_descendants=mesh_descendants,
        )

    active_vector: VectorSearcher | None = vector_searcher
    if vector_channel is not None and embed_query is not None:
        channel_size = len(vector_channel)
        if channel_size < 0:
            raise ValueError("vector channel size must be non-negative")
        vector_depth = min(depth, channel_size)
        if vector_depth > 0:
            query_vector = embed_query(cleaned)
            vector_hits = vector_channel.search(query_vector, limit=vector_depth)
        else:
            vector_hits = []
        channels[DENSE_VECTOR] = [str(pmid) for pmid, _score in vector_hits]
    elif active_vector is None and vector_index is not None:
        # The pairing validation above guarantees embed_model is present here.
        assert embed_model is not None
        assert binding_identity is not None
        active_vector = _default_vector_searcher(
            vector_index,
            embed_model,
            device=device,
            expect_embedding_model=expect_embedding_model,
            expect_corpus_sha256=binding_identity,
        )
    if active_vector is not None and DENSE_VECTOR not in channels:
        dense_hits = active_vector(cleaned, depth)
        channels[DENSE_VECTOR] = [str(pmid) for pmid, _score in dense_hits]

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
    unresolved_vector_hits = 0
    for item in trace[:limit]:
        pmid = str(item["pmid"])
        source = lexical_cache.get(pmid) if lexical_cache is not None else None
        if source is None:
            document = fetch_document(db_path, pmid)
            if document is None:
                # A dense-channel hit referencing a record absent from the
                # text index: the hit is dropped and counted, never invented.
                unresolved_vector_hits += 1
                continue
            editorial = document.get("editorial")
            source = {
                "pmid": document["pmid"],
                "title": document["title"],
                "abstract": document["abstract"],
                "doi": document["doi"],
                "pmcid": document["pmcid"],
                "content_sha256": document.get("content_sha256"),
                "editorial_status": (
                    editorial.get("status")
                    if isinstance(editorial, dict)
                    else editorial
                ),
            }
        row = dict(source)
        row["fused_score"] = cast(float, item["score"])
        row["fusion_trace"] = item["channels"]
        results.append(row)

    active_reranker = reranker
    if active_reranker is None and rerank_model is not None:
        active_reranker = _default_reranker(rerank_model, device=device)
    rerank_applied = False
    if active_reranker is not None and results:
        top_k = _validate_rerank_top_k(rerank_top_k, limit)
        results = _apply_reranker(cleaned, results, active_reranker, top_k)
        rerank_applied = True

    resolved_match_mode = match_mode or ("and" if mesh_expand else "or")
    return {
        "query": cleaned,
        "expanded_query": expanded_query,
        "limit": limit,
        "match_mode": resolved_match_mode,
        "channels": channels,
        "channels_used": list(channels),
        "results": results,
        "fusion_trace": trace[:limit],
        "fusion_k": fusion_k,
        "fusion_weights": weights,
        "candidate_depth": depth,
        "rerank_applied": rerank_applied,
        "reranked": rerank_applied,
        "corpus_binding": binding_identity,
        "unresolved_vector_hits": unresolved_vector_hits,
        "total_candidates": len(trace),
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

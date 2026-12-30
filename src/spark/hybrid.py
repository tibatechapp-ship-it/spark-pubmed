"""Offline-first hybrid retrieval pipeline combining lexical, vector, RRF, and rerank."""
from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

from spark.mesh import expand_mesh_query
from spark.retrieval import explain_fusion, fetch_document, search
from spark.segment_index import SegmentIndex

VectorSearcher = Callable[[str, int], list[tuple[str, float]]]
RerankerFn = Callable[[str, list[str], int], list[dict[str, Any]]]


def _default_vector_searcher(
    vector_index_path: str | Path,
    embed_model_path: str | Path,
    *,
    device: str = "cpu",
    expected_model_id: str | None = None,
    expected_corpus_sha256: str | None = None,
) -> VectorSearcher:
    from spark.semantic import encode_texts
    from spark.vector_index import FaissCosineIndex

    index = FaissCosineIndex.load(
        vector_index_path,
        expected_model_id=expected_model_id,
        expected_corpus_sha256=expected_corpus_sha256,
    )

    def _run(query: str, limit: int) -> list[tuple[str, float]]:
        vec = encode_texts(embed_model_path, [query], device=device)
        return index.search(vec[0], limit=limit)

    return _run


def _default_reranker(model_path: str | Path, *, device: str = "cpu") -> RerankerFn:
    from spark.rerank import rerank as cross_encode_rerank

    def _run(query: str, passages: list[str], top_k: int) -> list[dict[str, Any]]:
        return cross_encode_rerank(
            model_path, query, passages, top_k=top_k, device=device
        )

    return _run


def hybrid_search(
    database: str | Path,
    query: str,
    *,
    limit: int = 10,
    candidate_pool: int = 50,
    match_mode: str = "or",
    segment_index: str | Path | None = None,
    vector_index: str | Path | None = None,
    embed_model: str | Path | None = None,
    rerank_model: str | Path | None = None,
    mesh_expand: bool = False,
    mesh_phrases: bool = False,
    mesh_descendants: bool = False,
    rrf_k: int = 60,
    channel_weights: dict[str, float] | None = None,
    device: str = "cpu",
    expected_model_id: str | None = None,
    expected_corpus_sha256: str | None = None,
    vector_searcher: VectorSearcher | None = None,
    reranker_fn: RerankerFn | None = None,
) -> dict[str, Any]:
    """Run deterministic offline-first hybrid search with auditable RRF fusion.

    Combines lexical retrieval (``SegmentIndex`` when supplied, otherwise SQLite
    FTS5), optional MeSH expansion (exact, phrase, or tree-number descendants),
    optional dense vector search (locally staged FAISS + SentenceTransformers),
    and optional bounded CrossEncoder reranking. Never downloads models or calls
    external APIs.
    """
    cleaned = query.strip()
    if not cleaned:
        raise ValueError("query must not be empty")
    if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
        raise ValueError("limit must be a positive integer")
    if (
        not isinstance(candidate_pool, int)
        or isinstance(candidate_pool, bool)
        or candidate_pool < limit
    ):
        raise ValueError("candidate_pool must be an integer >= limit")
    if (vector_index is None) != (embed_model is None) and vector_searcher is None:
        raise ValueError("vector_index and embed_model must be supplied together")

    db_path = Path(database)
    effective_query = cleaned
    if mesh_phrases or mesh_descendants or mesh_expand:
        if mesh_phrases or mesh_descendants:
            effective_query = expand_mesh_query(
                db_path,
                cleaned,
                match_phrases=mesh_phrases,
                include_descendants=mesh_descendants,
            )
        else:
            effective_query = expand_mesh_query(db_path, cleaned)

    channels: dict[str, list[str]] = {}
    if segment_index is not None:
        seg = SegmentIndex(segment_index)
        try:
            lex_hits = seg.search(cleaned, limit=candidate_pool, match_mode=match_mode)
        finally:
            seg.close()
        channels["lexical_segment"] = [str(row["pmid"]) for row in lex_hits]
    elif mesh_phrases or mesh_descendants:
        import sqlite3
        from contextlib import closing

        from spark.provenance import read_only_uri

        with closing(sqlite3.connect(read_only_uri(db_path), uri=True)) as conn:
            rows = conn.execute(
                """SELECT d.pmid FROM docs_fts
                JOIN docs AS d ON d.pmid = docs_fts.pmid
                WHERE docs_fts MATCH ?
                ORDER BY bm25(docs_fts), d.pmid
                LIMIT ?""",
                (effective_query, candidate_pool),
            ).fetchall()
        channels["lexical_fts5_mesh"] = [str(row[0]) for row in rows]
    else:
        lex_hits = search(
            db_path,
            cleaned,
            limit=candidate_pool,
            match_mode=match_mode,
            mesh_expand=mesh_expand,
        )
        channels["lexical_fts5"] = [str(row["pmid"]) for row in lex_hits]

    active_vector = vector_searcher
    if active_vector is None and vector_index is not None and embed_model is not None:
        active_vector = _default_vector_searcher(
            vector_index,
            embed_model,
            device=device,
            expected_model_id=expected_model_id,
            expected_corpus_sha256=expected_corpus_sha256,
        )
    if active_vector is not None:
        dense_hits = active_vector(cleaned, candidate_pool)
        channels["dense_vector"] = [str(pmid) for pmid, _score in dense_hits]

    fused = explain_fusion(channels, k=rrf_k, weights=channel_weights)
    hydrated: list[dict[str, Any]] = []
    for item in fused[: max(candidate_pool, limit)]:
        pmid = str(item["pmid"])
        doc = fetch_document(db_path, pmid)
        if doc is None:
            continue
        hydrated.append(
            {
                "pmid": pmid,
                "title": doc.get("title", ""),
                "abstract": doc.get("abstract", ""),
                "journal": doc.get("journal", ""),
                "pub_year": doc.get("pub_year"),
                "content_sha256": doc.get("content_sha256"),
                "editorial": doc.get("editorial"),
                "rrf_score": item["score"],
                "channel_ranks": item["channels"],
            }
        )

    reranked = False
    active_reranker = reranker_fn
    if active_reranker is None and rerank_model is not None:
        active_reranker = _default_reranker(rerank_model, device=device)
    if active_reranker is not None and hydrated:
        rerank_pool = hydrated[: min(len(hydrated), 200)]
        passages = [
            f"{row['title']}\n{row['abstract']}".strip() or row["pmid"]
            for row in rerank_pool
        ]
        reranked_rows = active_reranker(
            cleaned, passages, min(limit, len(passages))
        )
        ordered: list[dict[str, Any]] = []
        for ranked in reranked_rows:
            entry = dict(rerank_pool[int(ranked["index"])])
            entry["rerank_score"] = float(ranked["score"])
            ordered.append(entry)
        results = ordered
        reranked = True
    else:
        results = hydrated[:limit]

    return {
        "query": cleaned,
        "expanded_query": effective_query if effective_query != cleaned else None,
        "match_mode": match_mode,
        "channels_used": list(channels.keys()),
        "fusion_k": rrf_k,
        "reranked": reranked,
        "total_candidates": len(hydrated),
        "results": results,
    }

"""Python-native lexical retrieval and rank fusion."""
from __future__ import annotations

import sqlite3


def search(
    database: str,
    query: str,
    limit: int = 100,
    *,
    mesh_expand: bool = False,
) -> list[dict[str, object]]:
    """Search FTS5 and optionally expand an exact MeSH preferred term/synonym."""
    if not query.strip():
        raise ValueError("query must not be empty")
    if not 1 <= limit <= 1000:
        raise ValueError("limit must be between 1 and 1000")
    if mesh_expand:
        from spark.mesh import expand_mesh_query

        with sqlite3.connect(database) as connection:
            exists = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mesh_terms'"
            ).fetchone()
        if exists is None:
            raise ValueError("MeSH index not found; run 'spark mesh-ingest' first")
        query = expand_mesh_query(database, query)
    connection = sqlite3.connect(database)
    connection.row_factory = sqlite3.Row
    try:
        rows = connection.execute(
            """SELECT d.pmid,d.title,d.abstract,d.doi,d.pmcid,bm25(docs_fts) AS score
            FROM docs_fts JOIN docs AS d ON d.pmid=docs_fts.pmid
            WHERE docs_fts MATCH ? ORDER BY score LIMIT ?""",
            (query, limit),
        ).fetchall()
        return [dict(row) for row in rows]
    finally:
        connection.close()


def reciprocal_rank_fusion(
    rankings: list[list[str]], *, k: int = 60, weights: list[float] | None = None
) -> list[tuple[str, float]]:
    """Fuse ranked identifier lists using weighted reciprocal-rank fusion."""
    if k < 1:
        raise ValueError("k must be positive")
    if weights is None:
        weights = [1.0] * len(rankings)
    if len(weights) != len(rankings) or any(weight < 0 for weight in weights):
        raise ValueError("weights must be non-negative and match rankings")
    scores: dict[str, float] = {}
    for ranking, weight in zip(rankings, weights, strict=True):
        for rank, identifier in enumerate(ranking, start=1):
            scores[identifier] = scores.get(identifier, 0.0) + weight / (k + rank)
    return sorted(scores.items(), key=lambda item: (-item[1], item[0]))

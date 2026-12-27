"""Python-native lexical retrieval and rank fusion."""
from __future__ import annotations

import math
import sqlite3
from pathlib import Path

from spark.config import load_settings

MAX_QUERY_CHARS = 4096
MAX_QUERY_TOKENS = 64


def build_fts_query(user_query: str) -> str:
    """Convert free text into a safe FTS5 expression.

    Every whitespace-separated token is wrapped in double quotes with internal
    quotes escaped, so user input cannot inject FTS5 operators, column filters
    or unbalanced syntax that crashes MATCH. Tokens are joined by spaces, which
    FTS5 treats as an implicit AND. Operator syntax is deliberately not exposed
    through this entry point; MeSH expansion builds its own quoted OR expression.

    Oversized queries fail closed instead of reaching MATCH, so a pathological
    input can never turn into an unbounded query plan or memory spike.
    """
    tokens = user_query.split()
    if not tokens:
        raise ValueError("query must not be empty")
    if len(user_query) > MAX_QUERY_CHARS or len(tokens) > MAX_QUERY_TOKENS:
        raise ValueError(
            f"query must not exceed {MAX_QUERY_CHARS} characters or {MAX_QUERY_TOKENS} tokens"
        )
    return " ".join('"' + token.replace('"', '""') + '"' for token in tokens)


def build_fts_query_relaxed(user_query: str) -> str:
    """OR-relaxed variant of :func:`build_fts_query` (experiment E1).

    Identical quoting and size guards; tokens are joined with explicit ``OR``
    so a document matching at least one term stays retrievable even when other
    query terms are absent from it. BM25 over the OR expression still ranks
    documents that match more and rarer terms higher, which turns the hard
    token conjunction of the baseline into a soft conjunction. Stop-word
    removal and phrase prioritisation are deliberately NOT part of this change:
    they belong to separate follow-up experiments and must be measured
    independently on the frozen E0 set.
    """
    tokens = user_query.split()
    if not tokens:
        raise ValueError("query must not be empty")
    if len(user_query) > MAX_QUERY_CHARS or len(tokens) > MAX_QUERY_TOKENS:
        raise ValueError(
            f"query must not exceed {MAX_QUERY_CHARS} characters or {MAX_QUERY_TOKENS} tokens"
        )
    return " OR ".join('"' + token.replace('"', '""') + '"' for token in tokens)


def search(
    database: str,
    query: str,
    limit: int = 100,
    *,
    mesh_expand: bool = False,
    match_mode: str = "and",
) -> list[dict[str, object]]:
    """Search FTS5 and optionally expand an exact MeSH preferred term/synonym.

    User text is never passed to MATCH raw: it is converted into a quoted
    expression by :func:`build_fts_query` (strict conjunction, the frozen
    baseline behaviour) or :func:`build_fts_query_relaxed` (``match_mode="or"``,
    experiment E1), so malformed or hostile input can neither crash SQLite nor
    change query semantics. Unknown modes fail closed.
    """
    settings = load_settings()
    if not query.strip():
        raise ValueError("query must not be empty")
    if match_mode not in {"and", "or"}:
        raise ValueError("match_mode must be 'and' or 'or'")
    if mesh_expand and match_mode != "and":
        raise ValueError(
            "match_mode='or' is not supported together with mesh_expand; "
            "MeSH expansion already builds its own OR expression"
        )
    if not 1 <= limit <= settings.max_search_limit:
        raise ValueError(f"limit must be between 1 and {settings.max_search_limit}")
    if mesh_expand:
        from spark.mesh import expand_mesh_query

        if not Path(database).is_file():
            raise ValueError("MeSH index not found; run 'spark mesh-ingest' first")
        with sqlite3.connect(f"file:{database}?mode=ro", uri=True) as connection:
            exists = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mesh_terms'"
            ).fetchone()
        if exists is None:
            raise ValueError("MeSH index not found; run 'spark mesh-ingest' first")
        expression = expand_mesh_query(database, query)
    else:
        if not Path(database).is_file():
            raise ValueError(
                "index database is missing or uninitialized; run 'spark ingest' first"
            )
        expression = (
            build_fts_query_relaxed(query)
            if match_mode == "or"
            else build_fts_query(query)
        )
    # Read paths never create or mutate the index: a wrong path fails closed
    # on a read-only connection instead of materializing an empty database.
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    try:
        rows = connection.execute(
            """SELECT d.pmid,d.title,d.abstract,d.doi,d.pmcid,bm25(docs_fts) AS score
            FROM docs_fts JOIN docs AS d ON d.pmid=docs_fts.pmid
            WHERE docs_fts MATCH ? ORDER BY score, d.pmid LIMIT ?""",
            (expression, limit),
        ).fetchall()
        return [dict(row) for row in rows]
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc):
            raise ValueError(
                "index database is missing or uninitialized; run 'spark ingest' first"
            ) from exc
        raise ValueError(f"invalid search expression: {exc}") from exc
    finally:
        connection.close()


def reciprocal_rank_fusion(
    rankings: list[list[str]], *, k: int = 60, weights: list[float] | None = None
) -> list[tuple[str, float]]:
    """Fuse ranked identifier lists with weighted reciprocal-rank fusion.

    Repeated identifiers in one input ranking contribute only at their first
    position. This prevents duplicate rows from artificially amplifying a source.
    """
    if not isinstance(k, int) or isinstance(k, bool) or k < 1:
        raise ValueError("k must be a positive integer")
    if weights is None:
        weights = [1.0] * len(rankings)
    if len(weights) != len(rankings) or any(
        isinstance(weight, bool)
        or not isinstance(weight, (int, float))
        or not math.isfinite(weight)
        or weight < 0
        for weight in weights
    ):
        raise ValueError("weights must be finite, non-negative and match rankings")
    scores: dict[str, float] = {}
    for ranking, weight in zip(rankings, weights, strict=True):
        seen: set[str] = set()
        for rank, identifier in enumerate(ranking, start=1):
            if not isinstance(identifier, str) or not identifier.strip():
                raise ValueError("ranking identifiers must be non-empty strings")
            if identifier in seen:
                continue
            seen.add(identifier)
            scores[identifier] = scores.get(identifier, 0.0) + weight / (k + rank)
    return sorted(scores.items(), key=lambda item: (-item[1], item[0]))


def explain_fusion(
    channels: dict[str, list[str]],
    *,
    k: int = 60,
    weights: dict[str, float] | None = None,
) -> list[dict[str, object]]:
    """Return an auditable RRF ranking with per-channel rank and score contribution.

    This is a diagnostic view of the same weighted RRF equation, not a new
    relevance model. Duplicate identifiers count only at their first channel rank.
    """
    if not isinstance(k, int) or isinstance(k, bool) or k < 1:
        raise ValueError("k must be a positive integer")
    if not channels or any(not isinstance(name, str) or not name.strip() for name in channels):
        raise ValueError("channels must have non-empty names")
    effective_weights = (
        {name: 1.0 for name in channels} if weights is None else weights
    )
    if set(effective_weights) != set(channels):
        raise ValueError("weights must name every channel exactly once")
    if any(
        isinstance(weight, bool)
        or not isinstance(weight, (int, float))
        or not math.isfinite(weight)
        or weight < 0
        for weight in effective_weights.values()
    ):
        raise ValueError("weights must be finite and non-negative")

    trace: dict[str, dict[str, object]] = {}
    for channel, ranking in channels.items():
        seen: set[str] = set()
        weight = effective_weights[channel]
        for rank, identifier in enumerate(ranking, start=1):
            if not isinstance(identifier, str) or not identifier.strip():
                raise ValueError("ranking identifiers must be non-empty strings")
            if identifier in seen:
                continue
            seen.add(identifier)
            contribution = weight / (k + rank)
            item = trace.setdefault(
                identifier,
                {"pmid": identifier, "score": 0.0, "channels": {}},
            )
            item["score"] = float(item["score"]) + contribution
            item["channels"][channel] = {
                "rank": rank,
                "weight": weight,
                "contribution": contribution,
            }
    return sorted(trace.values(), key=lambda item: (-float(item["score"]), str(item["pmid"])))

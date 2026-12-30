"""Python-native lexical retrieval and rank fusion."""
from __future__ import annotations

import json
import math
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

from spark.config import load_settings
from spark.ingest import contains_arabic, normalize_arabic
from spark.notices import editorial_status, editorial_statuses
from spark.provenance import read_only_uri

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


# Experiment E4: pre-registered generic-word list, fixed before any E4
# measurement and never iterated against E0 relevance judgments.
#
# Provenance (frozen docs/e0/diagnosis/ evidence, phase 1):
#   * interrogatives and auxiliaries dominate the single-killer tokens that
#     empty the strict AND intersection (Does x7 queries, What x3, Which x2,
#     How, Do, have) while carrying no title/abstract discriminative power;
#   * the function-word tier follows standard IR stop-word conventions
#     (high document frequency, non-discriminative in title/abstract matching).
#
# Deliberately NOT in the list:
#   * content words even when they are killers in the diagnosis (stratify,
#     tumour, predict, reduce, PD-1) -- removing them would tune toward this
#     corpus and this test set;
#   * negation words (not, no, nor, without, never) -- dropping them can
#     invert query meaning.
GENERIC_QUERY_WORDS: frozenset[str] = frozenset({
    # interrogatives
    "do", "does", "did", "what", "which", "how", "who", "whom", "whose",
    "when", "where", "why", "whether",
    # auxiliaries and copulas
    "is", "are", "was", "were", "be", "been", "being", "have", "has", "had",
    "can", "could", "should", "would", "will", "may", "might", "must",
    # determiners and pronouns
    "a", "an", "the", "it", "its", "their", "there", "they", "them",
    "that", "this", "these", "those", "we", "our", "you", "your",
    # prepositions and conjunctions
    "of", "in", "on", "for", "with", "to", "from", "by", "at", "as",
    "and", "or", "into", "about", "over", "between", "among",
    "during", "after", "before", "than", "then",
    # quantifiers and intensifiers
    "such", "any", "each", "other", "more", "most", "very", "also", "both",
})

_LOOKUP_STRIP = "?!.,;:'\"()[]{}"


def _generic_lookup_form(token: str) -> str:
    """Normalise one raw whitespace token for the generic-word lookup only.

    Case-folded with edge punctuation removed (questions end in ``?``); the
    emitted token itself is never rewritten, so FTS5 tokenization of kept
    tokens is identical to the strict builder.
    """
    return token.strip(_LOOKUP_STRIP).lower()


def build_fts_query_narrow(user_query: str) -> str:
    """Generic-word-filtered variant of :func:`build_fts_query` (experiment E4).

    Identical quoting, escaping and size guards as the strict builder; tokens
    whose normalised form is in ``GENERIC_QUERY_WORDS`` are dropped before the
    remaining content tokens are joined with the same implicit AND. Removing
    an AND term can only enlarge the candidate set, so no previously reachable
    document becomes unreachable; BM25 ranking over the shorter expression is
    what may change. A query made entirely of generic words fails closed
    instead of degrading into an unbounded match.
    """
    tokens = user_query.split()
    if not tokens:
        raise ValueError("query must not be empty")
    if len(user_query) > MAX_QUERY_CHARS or len(tokens) > MAX_QUERY_TOKENS:
        raise ValueError(
            f"query must not exceed {MAX_QUERY_CHARS} characters or {MAX_QUERY_TOKENS} tokens"
        )
    content = [
        token
        for token in tokens
        if _generic_lookup_form(token) not in GENERIC_QUERY_WORDS
    ]
    if not content:
        raise ValueError("query contains only generic words; nothing left to search")
    return " ".join('"' + token.replace('"', '""') + '"' for token in content)


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _build_meta_filters(
    *,
    year_from: int | None,
    year_to: int | None,
    language: str | None,
    journal: str | None,
    pub_type: str | None,
) -> tuple[list[str], list[object]]:
    if isinstance(year_from, bool) or isinstance(year_to, bool):
        raise ValueError("year_from and year_to must be integers, not booleans")
    if year_from is not None and year_to is not None and year_from > year_to:
        raise ValueError("year_from must not exceed year_to")
    clauses: list[str] = []
    params: list[object] = []
    if year_from is not None:
        clauses.append("m.pub_year >= ?")
        params.append(int(year_from))
    if year_to is not None:
        clauses.append("m.pub_year <= ?")
        params.append(int(year_to))
    if language is not None and language.strip():
        clauses.append("m.language = ?")
        params.append(language.strip().lower())
    if journal is not None and journal.strip():
        clauses.append("LOWER(m.journal) LIKE ? ESCAPE '\\'")
        params.append(f"%{_escape_like(journal.strip().lower())}%")
    if pub_type is not None and pub_type.strip():
        clauses.append("LOWER(m.pub_types_json) LIKE ? ESCAPE '\\'")
        params.append(f"%{_escape_like(pub_type.strip().lower())}%")
    return clauses, params


def _with_editorial_status(
    connection: sqlite3.Connection, rows: list[sqlite3.Row]
) -> list[dict[str, object]]:
    statuses = editorial_statuses(connection, [str(row["pmid"]) for row in rows])
    return [
        {**dict(row), "editorial_status": statuses[str(row["pmid"])]["status"]}
        for row in rows
    ]


def search(
    database: str | Path,
    query: str,
    limit: int = 100,
    *,
    mesh_expand: bool = False,
    match_mode: str | None = None,
    year_from: int | None = None,
    year_to: int | None = None,
    language: str | None = None,
    journal: str | None = None,
    pub_type: str | None = None,
    offset: int = 0,
) -> list[dict[str, object]]:
    """Search FTS5 and optionally expand an exact MeSH preferred term/synonym.

    ``match_mode=None`` (the default) resolves to the adopted E1 OR-relaxed
    policy (ADR-0004), except when ``mesh_expand`` is set, where it resolves to
    strict ``"and"`` because MeSH expansion builds its own OR expression.
    Explicit modes are honoured unchanged: ``"and"`` reproduces the frozen
    baseline byte-identically, ``"or"`` is experiment E1 and ``"narrow"`` is
    experiment E4.

    User text is never passed to MATCH raw: it is converted into a quoted
    expression by :func:`build_fts_query` (strict conjunction),
    :func:`build_fts_query_relaxed` (E1) or :func:`build_fts_query_narrow`
    (E4), so malformed or hostile input can neither crash SQLite nor change
    query semantics. Unknown modes fail closed.

    ``offset`` pages past the first ``limit`` results of the same deterministic
    ordering (``ORDER BY score, d.pmid``), so callers can sweep complete result
    ranges until exhaustion instead of truncating at a fixed window. Negative
    offsets fail closed.
    """
    settings = load_settings()
    if not query.strip():
        raise ValueError("query must not be empty")
    if offset < 0:
        raise ValueError("offset must be non-negative")
    if match_mode is None:
        match_mode = "and" if mesh_expand else "or"
    if match_mode not in {"and", "or", "narrow"}:
        raise ValueError("match_mode must be 'and', 'or' or 'narrow'")
    if mesh_expand and match_mode != "and":
        raise ValueError(
            "match_mode='or'/'narrow' is not supported together with mesh_expand; "
            "MeSH expansion already builds its own OR expression"
        )
    if isinstance(limit, bool) or not 1 <= limit <= settings.max_search_limit:
        raise ValueError(f"limit must be between 1 and {settings.max_search_limit}")
    if mesh_expand:
        from spark.mesh import expand_mesh_query

        if not Path(database).is_file():
            raise ValueError("MeSH index not found; run 'spark mesh-ingest' first")
        with closing(sqlite3.connect(read_only_uri(database), uri=True)) as connection:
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
            else build_fts_query_narrow(query)
            if match_mode == "narrow"
            else build_fts_query(query)
        )
    # Read paths never create or mutate the index: a wrong path fails closed
    # on a read-only connection instead of materializing an empty database.
    filter_clauses, filter_params = _build_meta_filters(
        year_from=year_from,
        year_to=year_to,
        language=language,
        journal=journal,
        pub_type=pub_type,
    )
    meta_join = " JOIN docs_meta AS m ON m.pmid=d.pmid" if filter_clauses else ""
    meta_where = f" AND {' AND '.join(filter_clauses)}" if filter_clauses else ""

    connection = sqlite3.connect(read_only_uri(database), uri=True)
    connection.row_factory = sqlite3.Row
    try:
        if filter_clauses:
            has_meta = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='docs_meta'"
            ).fetchone()
            if has_meta is None:
                raise ValueError(
                    "bibliographic filters require docs_meta; re-ingest with current SPARK"
                )
        if not mesh_expand and contains_arabic(query):
            has_ar = connection.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='docs_fts_ar'"
            ).fetchone()
            if has_ar is not None:
                norm_query = normalize_arabic(query)
                if norm_query.strip():
                    ar_expr = (
                        build_fts_query_relaxed(norm_query)
                        if match_mode == "or"
                        else build_fts_query_narrow(norm_query)
                        if match_mode == "narrow"
                        else build_fts_query(norm_query)
                    )
                    ar_rows = connection.execute(
                        f"""SELECT d.pmid,d.title,d.abstract,d.doi,d.pmcid,
                                   bm25(docs_fts_ar) AS score
                        FROM docs_fts_ar JOIN docs AS d ON d.pmid=docs_fts_ar.pmid{meta_join}
                        WHERE docs_fts_ar MATCH ?{meta_where}
                        ORDER BY score, d.pmid LIMIT ? OFFSET ?""",
                        (ar_expr, *filter_params, limit, offset),
                    ).fetchall()
                    if ar_rows:
                        return _with_editorial_status(connection, ar_rows)
        rows = connection.execute(
            f"""SELECT d.pmid,d.title,d.abstract,d.doi,d.pmcid,bm25(docs_fts) AS score
            FROM docs_fts JOIN docs AS d ON d.pmid=docs_fts.pmid{meta_join}
            WHERE docs_fts MATCH ?{meta_where}
            ORDER BY score, d.pmid LIMIT ? OFFSET ?""",
            (expression, *filter_params, limit, offset),
        ).fetchall()
        return _with_editorial_status(connection, rows)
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

    trace: dict[str, dict[str, Any]] = {}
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


def fetch_document(database: str | Path, pmid: str) -> dict[str, Any] | None:
    """Return one document with parsed MeSH terms and optional docs_meta fields."""
    if not pmid or not pmid.isdigit() or int(pmid) <= 0:
        raise ValueError("pmid must be a positive integer string")
    if not Path(database).is_file():
        raise ValueError(
            "index database is missing or uninitialized; run 'spark ingest' first"
        )
    connection = sqlite3.connect(read_only_uri(database), uri=True)
    connection.row_factory = sqlite3.Row
    try:
        row = connection.execute(
            "SELECT pmid, title, abstract, doi, pmcid, mesh_json, content_sha256 "
            "FROM docs WHERE pmid=?",
            (pmid,),
        ).fetchone()
        if row is None:
            return None
        doc: dict[str, Any] = {
            "pmid": str(row["pmid"]),
            "title": str(row["title"]),
            "abstract": str(row["abstract"]),
            "doi": str(row["doi"]),
            "pmcid": str(row["pmcid"]),
            "mesh": json.loads(row["mesh_json"]),
            "content_sha256": str(row["content_sha256"]),
        }
        doc["editorial"] = editorial_status(connection, doc["pmid"])
        has_meta = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='docs_meta'"
        ).fetchone()
        if has_meta is not None:
            meta_row = connection.execute(
                "SELECT journal, pub_year, language, pub_types_json, authors_json "
                "FROM docs_meta WHERE pmid=?",
                (pmid,),
            ).fetchone()
            if meta_row is not None:
                doc["meta"] = {
                    "journal": str(meta_row["journal"]),
                    "pub_year": meta_row["pub_year"],
                    "language": str(meta_row["language"]),
                    "pub_types": json.loads(meta_row["pub_types_json"]),
                    "authors": json.loads(meta_row["authors_json"]),
                }
        return doc
    finally:
        connection.close()

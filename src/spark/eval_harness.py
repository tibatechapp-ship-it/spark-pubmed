"""TREC-compatible evaluation harness for SPARK retrieval runs.

Complements :mod:`spark.evaluation` (the E0 ``R``/``N``/``U`` adjudicated
protocol) with the shared TREC conventions used by the wider community:
three-column qrels lines, ``qid Q0 docno rank score`` runfiles, and
trec_eval-compatible metrics. ``nDCG@k`` follows the trec_eval/ir-measures
convention — linear gain (``g = rel``) with a ``log2(rank + 1)`` discount —
which was cross-checked empirically against ``ir-measures`` 0.4.3 during
development. When the optional ``ir-measures`` package is installed the
harness can re-score a run independently and report whether both
implementations agree.
"""
from __future__ import annotations

import json
import math
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from spark import __version__
from spark.provenance import sha256_file

Q0 = "Q0"


def load_trec_qrels(path: str | Path) -> dict[str, dict[str, int]]:
    """Parse a TREC qrels file (``qid iter docno grade`` per line).

    Blank lines and ``#`` comment lines are skipped. Grades must be
    non-negative integers; malformed lines fail with the line number.
    A (qid, docno) pair judged twice with different grades is a conflict:
    the last line silently winning would make every downstream metric a
    function of file order, so conflicting judgments are rejected while an
    exact duplicate line is tolerated.
    """
    qrels: dict[str, dict[str, int]] = {}
    judged: dict[tuple[str, str], tuple[int, int]] = {}
    for line_number, raw in enumerate(
        Path(path).read_text(encoding="utf-8").splitlines(), start=1
    ):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) != 4:
            raise ValueError(f"qrels line {line_number}: expected 4 columns")
        query_id, _iteration, docno, grade_text = parts
        try:
            grade = int(grade_text)
        except ValueError as exc:
            raise ValueError(
                f"qrels line {line_number}: grade {grade_text!r} is not an integer"
            ) from exc
        if grade < 0:
            raise ValueError(f"qrels line {line_number}: negative grade {grade}")
        previous = judged.get((query_id, docno))
        if previous is not None and previous[1] != grade:
            raise ValueError(
                f"qrels line {line_number}: conflicting grade {grade} for "
                f"{query_id}/{docno}; line {previous[0]} already judged {previous[1]}"
            )
        judged[(query_id, docno)] = (line_number, grade)
        qrels.setdefault(query_id, {})[docno] = grade
    if not qrels:
        raise ValueError(f"qrels file {path} contains no judgments")
    return qrels


def load_cds_topics(path: str | Path) -> list[dict[str, str]]:
    """Parse TREC CDS topic XML across both published formats.

    CDS 2014/2015 carry the topic number as an attribute with
    ``description``/``summary`` child text; CDS 2016/2017 carry a
    ``<number>`` child with ``disease``/``gene``/``demographic`` fields.
    Both are accepted and merged into one dict per topic, preserving
    document order.
    """
    import xml.etree.ElementTree as ET

    from spark.xml_guard import guard as guard_xml_prolog

    with Path(path).open("rb") as raw_stream:
        root = ET.parse(guard_xml_prolog(raw_stream)).getroot()
    topics: list[dict[str, str]] = []
    for element in root.iter("topic"):
        topic: dict[str, str] = {}
        kind, number = element.get("type"), element.get("number")
        if kind:
            topic["type"] = kind
        if number:
            topic["number"] = number.strip()
        for child in element:
            tag = child.tag.split("}")[-1]
            text = " ".join("".join(child.itertext()).split())
            if text:
                topic[tag] = text
        if topic.get("number"):
            topics.append(topic)
    if not topics:
        raise ValueError(f"topics file {path} contains no <topic> elements")
    return topics


def topic_query(topic: Mapping[str, str], fields: Iterable[str] | None = None) -> str:
    """Join the topic's non-empty content fields into one deterministic query.

    Defaults to the 2016/2017 structured fields when present, otherwise
    falls back to the 2014/2015 ``summary``/``description`` text.
    """
    if fields is None:
        structured = ("disease", "gene", "demographic")
        fields = structured if any(topic.get(f) for f in structured) else ("summary", "description")
    return " ".join(topic[field] for field in fields if topic.get(field))


def write_trec_runfile(
    path: str | Path, run_name: str, rankings: Mapping[str, Iterable[str]]
) -> Path:
    """Write rankings as a TREC runfile (``qid Q0 docno rank score run``)."""
    lines: list[str] = []
    for query_id in sorted(rankings):
        for rank, docno in enumerate(rankings[query_id], start=1):
            lines.append(f"{query_id} {Q0} {docno} {rank} {-rank} {run_name}")
    output = Path(path)
    output.write_text("".join(line + "\n" for line in lines), encoding="utf-8")
    return output


def read_trec_runfile(path: str | Path, depth: int | None = None) -> dict[str, list[str]]:
    """Read a TREC runfile into ``{qid: [docno, ...]}`` ordered by rank."""
    entries: dict[str, list[tuple[int, str]]] = {}
    for line_number, raw in enumerate(
        Path(path).read_text(encoding="utf-8").splitlines(), start=1
    ):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) != 6:
            raise ValueError(f"runfile line {line_number}: expected 6 columns")
        query_id, marker, docno, rank_text = parts[0], parts[1], parts[2], parts[3]
        if marker != Q0:
            raise ValueError(f"runfile line {line_number}: expected {Q0!r} marker")
        try:
            rank = int(rank_text)
        except ValueError as exc:
            raise ValueError(
                f"runfile line {line_number}: rank {rank_text!r} is not an integer"
            ) from exc
        if rank < 1:
            raise ValueError(f"runfile line {line_number}: rank {rank} < 1")
        entries.setdefault(query_id, []).append((rank, docno))
    rankings: dict[str, list[str]] = {}
    for query_id, ranked in entries.items():
        ranked.sort()
        seen: set[str] = set()
        docs: list[str] = []
        for _rank, docno in ranked:
            if docno in seen:
                raise ValueError(f"runfile query {query_id!r}: duplicate docno {docno}")
            seen.add(docno)
            docs.append(docno)
        rankings[query_id] = docs[:depth] if depth is not None else docs
    if not rankings:
        raise ValueError(f"runfile {path} contains no ranked results")
    return rankings


def _dcg(gains: list[int]) -> float:
    """trec_eval-style DCG: linear gain, ``log2(rank + 1)`` discount."""
    return sum(gain / math.log2(position + 1) for position, gain in enumerate(gains, 1))


def _validated_pairs(
    rankings: Mapping[str, Iterable[str]], qrels: Mapping[str, Mapping[str, int]]
) -> dict[str, list[str]]:
    if not rankings or set(rankings) != set(qrels):
        raise ValueError("rankings and qrels must contain the same non-empty query set")
    pairs: dict[str, list[str]] = {}
    for query_id in sorted(rankings):
        ranked = list(rankings[query_id])
        if any(not doc or doc != doc.strip() for doc in ranked):
            raise ValueError(f"ranking for {query_id!r} contains invalid docnos")
        if len(ranked) != len(set(ranked)):
            raise ValueError(f"ranking for {query_id!r} contains duplicate docnos")
        if not qrels[query_id]:
            raise ValueError(f"qrels for {query_id!r} are empty")
        pairs[query_id] = ranked
    return pairs


def evaluate_trec_run(
    rankings: Mapping[str, Iterable[str]],
    qrels: Mapping[str, Mapping[str, int]],
    *,
    ndcg_cutoff: int = 10,
    mrr_cutoff: int = 10,
    precision_cutoff: int = 5,
    recall_cutoff: int = 100,
) -> dict[str, Any]:
    """Score one run with trec_eval-compatible metrics over graded qrels.

    ``P@k`` and ``Recall@k`` treat any positive grade as relevant; a query
    without at least one positive grade is rejected, mirroring the strict
    stance of :func:`spark.evaluation.evaluate_run`.
    """
    if min(ndcg_cutoff, mrr_cutoff, precision_cutoff, recall_cutoff) < 1:
        raise ValueError("metric cutoffs must be positive")
    pairs = _validated_pairs(rankings, qrels)

    per_query: dict[str, dict[str, float | int]] = {}
    ndcgs: list[float] = []
    reciprocal_ranks: list[float] = []
    precisions: list[float] = []
    recalls: list[float] = []
    for query_id in sorted(pairs):
        ranked = pairs[query_id]
        grades = qrels[query_id]
        relevant = {doc for doc, grade in grades.items() if grade > 0}
        if not relevant:
            raise ValueError(f"query {query_id!r} has no positive qrel grade")

        gains = [grades.get(doc, 0) for doc in ranked[:ndcg_cutoff]]
        ideal = sorted(grades.values(), reverse=True)[:ndcg_cutoff]
        ndcg = _dcg(gains) / _dcg(ideal) if any(ideal) else 0.0

        first_relevant = next(
            (
                position
                for position, doc in enumerate(ranked[:mrr_cutoff], 1)
                if doc in relevant
            ),
            0,
        )
        reciprocal_rank = 1.0 / first_relevant if first_relevant else 0.0

        top_p = ranked[:precision_cutoff]
        precision = sum(1 for doc in top_p if doc in relevant) / precision_cutoff
        top_r = set(ranked[:recall_cutoff])
        recall = len(top_r & relevant) / len(relevant)

        ndcgs.append(ndcg)
        reciprocal_ranks.append(reciprocal_rank)
        precisions.append(precision)
        recalls.append(recall)
        per_query[query_id] = {
            "ndcg": round(ndcg, 6),
            "reciprocal_rank": reciprocal_rank,
            "precision": precision,
            "recall": recall,
            "relevant_total": len(relevant),
        }

    return {
        "query_count": len(per_query),
        "cutoffs": {
            "ndcg": ndcg_cutoff,
            "mrr": mrr_cutoff,
            "precision": precision_cutoff,
            "recall": recall_cutoff,
        },
        f"ndcg@{ndcg_cutoff}": sum(ndcgs) / len(ndcgs),
        f"mrr@{mrr_cutoff}": sum(reciprocal_ranks) / len(reciprocal_ranks),
        f"p@{precision_cutoff}": sum(precisions) / len(precisions),
        f"recall@{recall_cutoff}": sum(recalls) / len(recalls),
        "per_query": per_query,
    }


def crosscheck_with_ir_measures(
    rankings: Mapping[str, Iterable[str]],
    qrels: Mapping[str, Mapping[str, int]],
    *,
    ndcg_cutoff: int = 10,
    tolerance: float = 1e-9,
) -> dict[str, Any] | None:
    """Re-score the run with the optional ``ir-measures`` package.

    Returns ``None`` when the package is unavailable; otherwise reports both
    implementations' aggregate ``nDCG@k`` and whether they agree within
    ``tolerance``. Scores are synthetic (negative ranks) because only the
    ranking order matters.
    """
    try:
        import ir_measures
    except ImportError:
        return None
    run_scores = {
        query_id: {doc: -float(rank) for rank, doc in enumerate(ranked, 1)}
        for query_id, ranked in rankings.items()
    }
    aggregate = ir_measures.calc_aggregate(
        [ir_measures.NDCG @ ndcg_cutoff], dict(qrels), run_scores
    )
    theirs = next(iter(aggregate.values()))
    ours = evaluate_trec_run(
        rankings, qrels, ndcg_cutoff=ndcg_cutoff
    )[f"ndcg@{ndcg_cutoff}"]
    return {
        "measure": f"ndcg@{ndcg_cutoff}",
        "spark": ours,
        "ir_measures": theirs,
        "ir_measures_version": getattr(ir_measures, "__version__", "unknown"),
        "match": abs(ours - theirs) <= tolerance,
    }


def freeze_evaluation_manifest(
    artifacts: Mapping[str, str | Path],
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Hash evaluation artifacts into an immutable freeze manifest.

    Every artifact contributes its ``sha256`` and byte size; ``extra``
    carries run metadata such as the metrics summary and cutoffs.
    """
    hashed: dict[str, dict[str, Any]] = {}
    for name, path in artifacts.items():
        resolved = Path(path)
        if not resolved.is_file():
            raise ValueError(f"artifact {name!r} does not exist: {resolved}")
        hashed[name] = {
            "path": str(resolved),
            "sha256": sha256_file(resolved),
            "size_bytes": resolved.stat().st_size,
        }
    manifest: dict[str, Any] = {
        "tool": "spark",
        "version": __version__,
        "created_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "artifacts": hashed,
    }
    if extra:
        manifest.update(extra)
    return manifest


def write_json(path: str | Path, payload: Mapping[str, Any]) -> Path:
    """Write ``payload`` as pretty JSON and return the path."""
    output = Path(path)
    output.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return output

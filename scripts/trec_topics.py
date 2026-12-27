"""Auditable topic selection for TREC CDS evaluation."""
from __future__ import annotations


def select_trec_topics(
    topics: list[dict[str, str]], qrels: dict[str, dict[str, int]]
) -> tuple[list[dict[str, str]], list[str]]:
    """Keep every official topic with a non-empty summary, in source order.

    No year-specific topic cap or summary-length cutoff is applied. A topic
    with no usable summary is reported as excluded; missing qrels for any
    included topic are a hard error rather than a silently reduced benchmark.
    """
    selected = [topic for topic in topics if topic.get("summary", "").strip()]
    excluded_empty_summary = [
        topic["number"] for topic in topics if not topic.get("summary", "").strip()
    ]
    missing_qrels = [topic["number"] for topic in selected if topic["number"] not in qrels]
    if missing_qrels:
        raise ValueError(f"Topics missing qrels: {', '.join(missing_qrels)}")
    return selected, excluded_empty_summary

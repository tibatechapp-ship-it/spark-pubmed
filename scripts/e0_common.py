"""Shared selection logic for the E0 sample evaluation (used by both builders).

Selection rules (documented in docs/e0/results/e0-sample-2026-12-26/README.md):
- CDS 2015: topics 1-30.
- CDS 2016: the first 20 topics in official number order whose retrieval-visible
  ``summary`` fits SPARK's lexical bound (<= 64 whitespace tokens); topics with
  longer narratives are skipped so the query set and the evaluation runs share
  exactly the same topics.
- Corpus per topic: all PMIDs judged relevant (1 or 2) plus the first 80
  non-relevant (0) PMIDs in ascending PMID order.
"""
from __future__ import annotations

import xml.etree.ElementTree as ET
from pathlib import Path

BUILD = Path("/home/z/my-project/e0-build")
REPO = Path("/home/z/my-project/spark-pubmed")
ARTIFACTS_DIR = REPO / "docs/e0/results/e0-sample-2026-12-26"
MAX_QUERY_TOKENS = 64
N_CAP = 80
AUTHOR = "e0-builder-cds"
AUTHORED_AT = "2026-12-26T00:00:00+00:00"
EXPECTED_COLUMNS = [
    "query_id", "query_text", "information_need", "include_criteria",
    "exclude_criteria", "topic_stratum", "study_design_scope", "author_id",
    "authored_at_utc", "anchor_pmids_restricted", "anchor_source_restricted",
    "eligibility_status", "eligibility_reason",
]


def load_topics(path: Path) -> list[dict[str, str]]:
    from spark import xml_guard

    with path.open("rb") as stream:
        root = ET.parse(xml_guard.guard(stream)).getroot()
    topics: list[dict[str, str]] = []
    for element in root.iter("topic"):
        topic: dict[str, str] = {}
        if element.get("type"):
            topic["type"] = element.get("type")
        if element.get("number"):
            topic["number"] = element.get("number").strip()
        for child in element:
            tag = child.tag.split("}")[-1]
            text = " ".join("".join(child.itertext()).split())
            if text:
                topic[tag] = text
        if topic.get("number"):
            topics.append(topic)
    return topics


def load_qrels(path: Path) -> dict[str, dict[str, int]]:
    """Load TREC qrels; reject duplicate (topic, document) rows fail-closed."""
    qrels: dict[str, dict[str, int]] = {}
    seen: set[tuple[str, str]] = set()
    for line_number, line in enumerate(
        path.read_text(encoding="utf-8").splitlines(), 1
    ):
        parts = line.split()
        if len(parts) != 4:
            continue
        topic_id, _iteration, pmid, relevance = parts
        if (topic_id, pmid) in seen:
            raise ValueError(
                f"duplicate qrels judgment at line {line_number}: {topic_id}/{pmid}"
            )
        seen.add((topic_id, pmid))
        qrels.setdefault(topic_id, {})[pmid] = int(relevance)
    return qrels


def select_topics_2015() -> list[dict[str, str]]:
    topics = load_topics(BUILD / "topics-2015.xml")
    return [t for t in topics if len(t.get("summary", "").split()) <= MAX_QUERY_TOKENS]


def select_topics_2016(limit: int = 20) -> list[dict[str, str]]:
    topics = load_topics(BUILD / "topics-2016.xml")
    chosen: list[dict[str, str]] = []
    for topic in topics:
        if len(chosen) >= limit:
            break
        if len(topic.get("summary", "").split()) <= MAX_QUERY_TOKENS:
            chosen.append(topic)
    return chosen


def select_pmids(
    qrels: dict[str, dict[str, int]], topic_ids: list[str], n_cap: int | None = N_CAP
) -> list[str]:
    selected: list[str] = []
    seen: set[str] = set()
    for topic_id in topic_ids:
        judged = qrels.get(topic_id, {})
        relevant = sorted(pmid for pmid, label in judged.items() if label in (1, 2))
        non_relevant = sorted(pmid for pmid, label in judged.items() if label == 0)
        bounded = non_relevant if n_cap is None else non_relevant[:n_cap]
        for pmid in relevant + bounded:
            if pmid not in seen:
                seen.add(pmid)
                selected.append(pmid)
    return selected


def lowest_relevant_pmid(qrels: dict[str, dict[str, int]], topic_id: str) -> str | None:
    judged = qrels.get(topic_id, {})
    relevant = sorted(pmid for pmid, label in judged.items() if label in (1, 2))
    return relevant[0] if relevant else None


def write_topics_subset(topics: list[dict[str, str]], source_path: Path, out_path: Path) -> None:
    """Write a topics XML containing exactly the chosen topics, in source order."""
    chosen = {t["number"] for t in topics}
    from spark import xml_guard

    with source_path.open("rb") as stream:
        root_in = ET.parse(xml_guard.guard(stream)).getroot()
    out = ET.Element("topics")
    for element in root_in.iter("topic"):
        if (element.get("number") or "").strip() in chosen:
            out.append(element)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_bytes(
        b'<?xml version="1.0" encoding="UTF-8"?>\n' + ET.tostring(out, encoding="utf-8")
    )

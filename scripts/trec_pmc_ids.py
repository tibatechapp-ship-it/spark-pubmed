"""Map TREC CDS judgments (keyed by PMCID) onto PubMed PMIDs.

Input is NLM's ``PMC-ids.csv.gz`` (columns ``PMCID`` and ``PMID``).
"""
from __future__ import annotations

import csv
import gzip
from pathlib import Path


def load_pmc_to_pmid(path: str | Path) -> dict[str, str]:
    """Return ``{numeric PMCID: PMID}`` for rows that have both identifiers."""
    opener = gzip.open if str(path).endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8", newline="") as stream:
        return {
            row["PMCID"].removeprefix("PMC"): row["PMID"]
            for row in csv.DictReader(stream)
            if row["PMCID"] and row["PMID"] not in ("", "0")
        }


def remap_qrels(
    qrels: dict[str, dict[str, int]], mapping: dict[str, str]
) -> tuple[dict[str, dict[str, int]], int]:
    """Re-key judgments by PMID and count the judgments that have no PMID.

    When two PMCIDs share a PMID, the highest relevance label wins.
    """
    remapped: dict[str, dict[str, int]] = {}
    unmapped = 0
    for topic_id, judged in qrels.items():
        target = remapped.setdefault(topic_id, {})
        for pmcid, label in judged.items():
            pmid = mapping.get(pmcid)
            if pmid is None:
                unmapped += 1
                continue
            target[pmid] = max(label, target.get(pmid, label))
    return remapped, unmapped

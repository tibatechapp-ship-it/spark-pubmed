"""Shared validation helper for E0 corpus builders (run outside SPARK runtime)."""
from __future__ import annotations

import xml.etree.ElementTree as ET


def validate_article(article: ET.Element) -> tuple[str | None, bool]:
    """Validate one PubmedArticle element with SPARK's own record parser.

    Returns (pmid, is_valid). An article lacking a usable PMID or Article
    element is invalid and must be dropped before ingestion, because the
    coordinator rejects any file containing unnormalizable records (G-061).
    """
    from spark.ingest import _record

    record = _record(article)
    if record is None:
        return None, False
    return str(record["pmid"]), True

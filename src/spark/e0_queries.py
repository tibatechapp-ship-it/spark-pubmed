"""Eligibility and leakage validation for the E0 independent query set.

Implements the automated checks required by docs/E0_EVALUATION_PROTOCOL.md
section 2 before the query set may be frozen: complete predeclared criteria,
restricted anchor identity, no identifier leakage into the retrieval-visible
query text, UTC authoring timestamps, the target count, and documented topic
coverage. The validator never edits the data; it reports findings and fails
closed. Findings are advisory to human reviewers, never a substitute for the
independent review the protocol requires.
"""
from __future__ import annotations

import csv
import re
from datetime import datetime, timedelta
from pathlib import Path

EXPECTED_COLUMNS = [
    "query_id",
    "query_text",
    "information_need",
    "include_criteria",
    "exclude_criteria",
    "topic_stratum",
    "study_design_scope",
    "author_id",
    "authored_at_utc",
    "anchor_pmids_restricted",
    "anchor_source_restricted",
    "eligibility_status",
    "eligibility_reason",
]

REQUIRED_TEXT_COLUMNS = (
    "query_text",
    "information_need",
    "include_criteria",
    "exclude_criteria",
    "topic_stratum",
    "study_design_scope",
    "author_id",
    "authored_at_utc",
)

ELIGIBLE_STATUSES = {"eligible", "rejected", "revised"}

QUERY_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,31}$")
DOI_PATTERN = re.compile(r"\b10\.\d{4,9}/\S+", re.IGNORECASE)
URL_PATTERN = re.compile(r"(?:https?://|www\.)", re.IGNORECASE)
PMID_LIKE_PATTERN = re.compile(r"\b\d{7,8}\b")
ANCHOR_SEPARATOR_PATTERN = re.compile(r"[\s,;]+")


def _parse_utc_timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.strip())
    if parsed.tzinfo is None:
        raise ValueError("timestamp must include a UTC offset")
    if parsed.utcoffset() != timedelta(0):
        raise ValueError("timestamp must be UTC")
    return parsed


def _normalise_query_text(value: str) -> str:
    return " ".join(value.split()).casefold()


def validate_query_set(
    path: str | Path,
    *,
    target: int = 50,
    min_strata: int = 4,
    max_stratum_share: float = 0.5,
) -> dict[str, object]:
    """Validate a populated E0 query CSV against the freeze criteria.

    Returns a findings report; ``ok`` is true only when every check passes.
    Structural problems (missing file, template header mismatch, ragged rows)
    raise ValueError so the CLI fails closed with a JSON error object.
    """
    source = Path(path)
    if not source.is_file():
        raise ValueError(f"query file not found: {source}")
    if target < 1:
        raise ValueError("target must be a positive integer")
    if min_strata < 1:
        raise ValueError("min_strata must be a positive integer")
    if not 0.0 < max_stratum_share <= 1.0:
        raise ValueError("max_stratum_share must be within (0, 1]")

    with source.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != EXPECTED_COLUMNS:
            raise ValueError("query file header must match the docs/e0 template exactly")
        rows = list(reader)
    for row_number, row in enumerate(rows, start=1):
        if None in row or any(value is None for value in row.values()):
            raise ValueError(f"row {row_number} does not match the template column count")

    failures: list[dict[str, object]] = []

    def fail(row_number: int | None, query_id: str, check: str, detail: str) -> None:
        failures.append(
            {"row": row_number, "query_id": query_id, "check": check, "detail": detail}
        )

    seen_ids: dict[str, int] = {}
    seen_texts: dict[str, int] = {}
    strata: dict[str, int] = {}
    authors: dict[str, int] = {}
    eligible_count = 0

    for row_number, row in enumerate(rows, start=1):
        query_id = row["query_id"].strip()
        if not query_id:
            fail(row_number, "", "query_id", "query_id must not be empty")
        elif not QUERY_ID_PATTERN.fullmatch(query_id):
            fail(row_number, query_id, "query_id", "query_id does not match the allowed pattern")
        elif query_id in seen_ids:
            fail(row_number, query_id, "query_id", f"duplicate of row {seen_ids[query_id]}")
        else:
            seen_ids[query_id] = row_number

        for column in REQUIRED_TEXT_COLUMNS:
            if not row[column].strip():
                fail(row_number, query_id, column, f"{column} must not be empty")

        query_text = row["query_text"].strip()
        if not query_text:
            fail(row_number, query_id, "query_text", "query_text must not be empty")
        else:
            normalised = _normalise_query_text(query_text)
            if normalised in seen_texts:
                fail(
                    row_number,
                    query_id,
                    "query_text",
                    f"duplicates the wording of row {seen_texts[normalised]}",
                )
            else:
                seen_texts[normalised] = row_number
            if DOI_PATTERN.search(query_text):
                fail(row_number, query_id, "query_text_leakage", "query text contains a DOI")
            if URL_PATTERN.search(query_text):
                fail(row_number, query_id, "query_text_leakage", "query text contains a URL")
            if PMID_LIKE_PATTERN.search(query_text):
                fail(
                    row_number,
                    query_id,
                    "query_text_leakage",
                    "query text contains a PMID-like number",
                )

        try:
            _parse_utc_timestamp(row["authored_at_utc"])
        except ValueError as exc:
            fail(row_number, query_id, "authored_at_utc", str(exc))

        status = row["eligibility_status"].strip()
        if status not in ELIGIBLE_STATUSES:
            fail(
                row_number,
                query_id,
                "eligibility_status",
                f"status must be one of {sorted(ELIGIBLE_STATUSES)}",
            )
        elif status == "eligible":
            eligible_count += 1
            anchors_raw = row["anchor_pmids_restricted"].strip()
            if not anchors_raw:
                fail(
                    row_number,
                    query_id,
                    "anchor_pmids_restricted",
                    "eligible queries need at least one anchor PMID",
                )
            else:
                for token in ANCHOR_SEPARATOR_PATTERN.split(anchors_raw):
                    if not token.isdigit():
                        fail(
                            row_number,
                            query_id,
                            "anchor_pmids_restricted",
                            f"anchor {token!r} is not a numeric PMID",
                        )
            if not row["anchor_source_restricted"].strip():
                fail(
                    row_number,
                    query_id,
                    "anchor_source_restricted",
                    "the anchor source must be recorded",
                )
            stratum = row["topic_stratum"].strip()
            if stratum:
                strata[stratum] = strata.get(stratum, 0) + 1
            author = row["author_id"].strip()
            if author:
                authors[author] = authors.get(author, 0) + 1
        elif not row["eligibility_reason"].strip():
            fail(
                row_number,
                query_id,
                "eligibility_reason",
                "rejected/revised rows must record the reason",
            )

    if eligible_count != target:
        fail(
            None,
            "",
            "eligible_query_count",
            f"{eligible_count} eligible queries found; freeze requires exactly {target}",
        )
    if strata:
        if len(strata) < min_strata:
            fail(
                None,
                "",
                "topic_stratum_coverage",
                f"{len(strata)} strata found; freeze requires at least {min_strata}",
            )
        share = max(strata.values()) / max(eligible_count, 1)
        if share > max_stratum_share:
            fail(
                None,
                "",
                "topic_stratum_coverage",
                f"largest stratum covers {share:.2f} of eligible queries; "
                f"cap is {max_stratum_share}",
            )

    return {
        "ok": not failures,
        "file": str(source),
        "row_count": len(rows),
        "eligible_count": eligible_count,
        "target": target,
        "topic_strata": dict(sorted(strata.items())),
        "author_counts": dict(sorted(authors.items())),
        "failures": failures,
    }

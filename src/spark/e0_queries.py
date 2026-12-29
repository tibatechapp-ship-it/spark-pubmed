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
import json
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


JUDGMENT_COLUMNS = [
    "query_id",
    "pmid",
    "blind_record_id",
    "assessor_id",
    "initial_label",
    "initial_rationale",
    "judged_at_utc",
    "second_assessor_label",
    "second_assessor_rationale",
    "adjudication_label",
    "adjudicator_id",
    "adjudication_rationale",
    "system_run_ids_restricted",
    "pool_ranks_restricted",
    "record_metadata_checksum",
]

RELEVANCE_LABELS = {"R", "N", "U"}
HEX64_PATTERN = re.compile(r"^[0-9a-f]{64}$")


def _final_label(row: dict[str, str]) -> str:
    """Adjudicated label when present, otherwise the agreed initial label."""
    return row["adjudication_label"].strip() or row["initial_label"].strip()


def validate_e0_judgments(
    path: str | Path,
    queries_path: str | Path,
    *,
    target: int = 50,
) -> dict[str, object]:
    """Validate a populated E0 judgments CSV against the freeze criteria.

    Fails closed unless: the header matches the docs/e0 template exactly, every
    (query_id, pmid) pair and blind id is unique, every eligible query from the
    query set is covered, both initial assessor labels are present and valid,
    adjudication exists exactly when the two initial labels differ, record
    metadata checksums are hex SHA-256 values, and every eligible query keeps
    at least one adjudicated relevant record in its pool.
    """
    source = Path(path)
    if not source.is_file():
        raise ValueError(f"judgment file not found: {source}")
    query_report = validate_query_set(queries_path, target=target)
    if not query_report["ok"]:
        raise ValueError(
            "referenced query set failed validation; fix queries first: "
            + json.dumps(query_report["failures"])
        )
    with Path(queries_path).open(newline="", encoding="utf-8") as queries_handle:
        eligible_ids = {
            row["query_id"].strip()
            for row in csv.DictReader(queries_handle)
            if row["eligibility_status"].strip() == "eligible"
        }

    with source.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != JUDGMENT_COLUMNS:
            raise ValueError("judgment file header must match the docs/e0 template exactly")
        rows = list(reader)
    for row_number, row in enumerate(rows, start=1):
        if None in row or any(value is None for value in row.values()):
            raise ValueError(f"row {row_number} does not match the template column count")

    failures: list[dict[str, object]] = []

    def fail(row_number: int | None, query_id: str, check: str, detail: str) -> None:
        failures.append(
            {"row": row_number, "query_id": query_id, "check": check, "detail": detail}
        )

    seen_pairs: dict[tuple[str, str], int] = {}
    seen_blind: dict[str, int] = {}
    covered_queries: set[str] = set()
    relevant_queries: set[str] = set()
    distribution: dict[str, int] = {"R": 0, "N": 0, "U": 0}

    for row_number, row in enumerate(rows, start=1):
        query_id = row["query_id"].strip()
        pmid = row["pmid"].strip()
        if not pmid.isdigit():
            fail(row_number, query_id, "pmid", f"pmid {pmid!r} is not numeric")
        pair = (query_id, pmid)
        if pair in seen_pairs:
            fail(row_number, query_id, "query_id/pmid", f"duplicate of row {seen_pairs[pair]}")
        else:
            seen_pairs[pair] = row_number
        if query_id not in eligible_ids:
            fail(row_number, query_id, "query_id",
                 "no eligible query with this id in the query set")
        else:
            covered_queries.add(query_id)

        blind = row["blind_record_id"].strip()
        if not blind:
            fail(row_number, query_id, "blind_record_id", "blind_record_id must not be empty")
        elif blind in seen_blind:
            fail(row_number, query_id, "blind_record_id", f"duplicate of row {seen_blind[blind]}")
        else:
            seen_blind[blind] = row_number

        if not row["assessor_id"].strip():
            fail(row_number, query_id, "assessor_id", "assessor_id must not be empty")

        labels = {}
        for column in ("initial_label", "second_assessor_label"):
            value = row[column].strip()
            labels[column] = value
            if value not in RELEVANCE_LABELS:
                fail(row_number, query_id, column,
                     f"label {value!r} must be one of {sorted(RELEVANCE_LABELS)}")

        try:
            _parse_utc_timestamp(row["judged_at_utc"])
        except ValueError as exc:
            fail(row_number, query_id, "judged_at_utc", str(exc))

        checksum = row["record_metadata_checksum"].strip()
        if not HEX64_PATTERN.fullmatch(checksum):
            fail(row_number, query_id, "record_metadata_checksum",
                 "record_metadata_checksum must be a 64-character lowercase hex SHA-256")

        adjudication = row["adjudication_label"].strip()
        agree = (
            labels["initial_label"] == labels["second_assessor_label"]
            and labels["initial_label"] in RELEVANCE_LABELS
        )
        if adjudication and adjudication not in RELEVANCE_LABELS:
            fail(row_number, query_id, "adjudication_label",
                 f"label {adjudication!r} must be one of {sorted(RELEVANCE_LABELS)}")
        if agree and adjudication:
            fail(row_number, query_id, "adjudication_label",
                 "adjudication recorded although both initial labels agree")
        if not agree and not adjudication:
            fail(row_number, query_id, "adjudication_label",
                 "initial labels differ; adjudication is required")
        if adjudication and not row["adjudicator_id"].strip():
            fail(row_number, query_id, "adjudicator_id",
                 "adjudicator_id must accompany an adjudication")
        if not adjudication and row["adjudicator_id"].strip():
            fail(row_number, query_id, "adjudicator_id",
                 "adjudicator_id recorded without an adjudication")

        final = _final_label(row)
        if final in RELEVANCE_LABELS:
            distribution[final] += 1
            if final == "R" and query_id in eligible_ids:
                relevant_queries.add(query_id)

    missing_coverage = sorted(eligible_ids - covered_queries)
    if missing_coverage:
        fail(None, "", "judgment_coverage",
             f"{len(missing_coverage)} eligible queries have no judgments: {missing_coverage[:5]}")
    no_relevant = sorted(eligible_ids - relevant_queries)
    if no_relevant:
        fail(None, "", "relevant_coverage",
             f"{len(no_relevant)} eligible queries have no adjudicated "
             f"relevant record: {no_relevant[:5]}")

    return {
        "ok": not failures,
        "file": str(source),
        "row_count": len(rows),
        "eligible_query_count": len(eligible_ids),
        "final_label_distribution": distribution,
        "adjudicated_disagreements": sum(
            1 for row in rows if row["adjudication_label"].strip()),
        "failures": failures,
    }

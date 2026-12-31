"""Phase-0 data contract: JSONL questions in, ranked document lists out.

The task contract is deliberately narrow and fail-closed:

* Input: one JSON object per line, each with a non-empty ``record_ID`` and a
  non-empty ``info_need`` string (the question). Any other shape is refused
  with the offending line number — a malformed file never reaches retrieval.
* Output: one JSON object per line with the ``record_ID`` echoed back and a
  ``documents`` list of 1–5 entries, each with a ``doc_id`` and an explicit,
  contiguous ``rank`` starting at 1, no duplicate identifiers.
* Empty-result policy is pinned (2026-12-30 review, P0-3): :func:`make_answer`
  is strict by default — a question that matched nothing is refused with
  :class:`EmptyResultPolicyError` so a silent empty answer can never mask a
  retrieval failure. Permissive mode is an explicit opt-in
  (``allow_empty=True``, CLI ``--allow-empty-result``) that emits an empty
  list with ``"status": "no_match"``.

No JSON content is ever executed; every field is treated as opaque text and
only validated for shape. This module has no I/O beyond the JSONL reader, no
retrieval and no network, so it can be pinned by tests before any corpus
exists.
"""
from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any, TextIO

MAX_INFO_NEED_CHARS = 4096  # mirrors spark.retrieval.MAX_QUERY_CHARS
MIN_DOCUMENTS = 1
MAX_DOCUMENTS = 5


class ContractError(ValueError):
    """Raised when an input or output violates the task contract."""


class EmptyResultPolicyError(ContractError):
    """Raised when a question matched no document and the policy is strict.

    Strict is the pinned default: an empty answer is refused so the conflict
    surfaces to the operator instead of padding the answer with non-matching
    documents or silently emitting an empty list. Permissive mode — an
    explicit ``allow_empty=True`` opt-in (CLI ``--allow-empty-result``) —
    emits an empty ``documents`` list plus ``"status": "no_match"`` instead.
    """


@dataclass(frozen=True)
class Question:
    """One parsed question line."""

    record_id: str
    info_need: str
    raw: dict[str, Any] = field(default_factory=dict)


def _require_text(value: Any, name: str, where: str) -> str:
    if not isinstance(value, str):
        raise ContractError(f"{where}: {name} must be a string")
    return value


def parse_question_line(
    line: str, line_number: int = 1, *, allow_empty_info_need: bool = False
) -> Question:
    """Parse and validate one input line; raise :class:`ContractError` on any violation."""
    where = f"line {line_number}"
    try:
        payload = json.loads(line)
    except json.JSONDecodeError as exc:
        raise ContractError(f"{where}: invalid JSON: {exc.msg} at char {exc.pos}") from exc
    if not isinstance(payload, dict):
        raise ContractError(f"{where}: expected a JSON object")
    record_id = _require_text(payload.get("record_ID"), "record_ID", where).strip()
    if not record_id:
        raise ContractError(f"{where}: record_ID is empty")
    if len(record_id) > 256:
        raise ContractError(f"{where}: record_ID exceeds 256 characters")
    request = payload.get("request")
    if not isinstance(request, dict):
        raise ContractError(f"{where}: missing or invalid 'request' object")
    info_need = _require_text(request.get("info_need"), "request.info_need", where).strip()
    if not info_need and not allow_empty_info_need:
        raise ContractError(f"{where}: request.info_need is empty")
    if len(info_need) > MAX_INFO_NEED_CHARS:
        raise ContractError(
            f"{where}: request.info_need exceeds {MAX_INFO_NEED_CHARS} characters"
        )
    return Question(record_id=record_id, info_need=info_need, raw=payload)


def iter_questions(
    stream: TextIO, *, allow_empty_info_need: bool = False
) -> Iterator[Question]:
    """Read a question JSONL stream, failing closed on the first violation."""
    seen_ids: set[str] = set()
    saw_any = False
    for line_number, line in enumerate(stream, 1):
        stripped = line.strip()
        if not stripped:
            continue  # tolerate blank separator lines; they carry no record
        saw_any = True
        question = parse_question_line(
            stripped, line_number, allow_empty_info_need=allow_empty_info_need
        )
        if question.record_id in seen_ids:
            raise ContractError(
                f"line {line_number}: duplicate record_ID {question.record_id!r}"
            )
        seen_ids.add(question.record_id)
        yield question
    if not saw_any:
        raise ContractError("question file is empty")


def _validate_documents(
    record_id: str,
    documents: Any,
    *,
    allow_empty: bool,
) -> list[dict[str, Any]]:
    if not isinstance(documents, list):
        raise ContractError(f"{record_id}: documents must be a list")
    if len(documents) > MAX_DOCUMENTS:
        raise ContractError(
            f"{record_id}: {len(documents)} documents exceeds the maximum of {MAX_DOCUMENTS}"
        )
    if not documents:
        if allow_empty:
            return []
        raise EmptyResultPolicyError(
            f"{record_id}: matched no document and the empty-result policy "
            "is strict; the task specification must rule on this case"
        )
    seen: set[str] = set()
    for position, entry in enumerate(documents, 1):
        if not isinstance(entry, dict):
            raise ContractError(f"{record_id}: document {position} is not an object")
        raw_doc_id = _require_text(
            entry.get("doc_id"), f"documents[{position}].doc_id", record_id
        )
        doc_id = raw_doc_id.strip()
        if not doc_id:
            raise ContractError(f"{record_id}: document {position} has an empty doc_id")
        if any(char.isspace() for char in doc_id):
            raise ContractError(
                f"{record_id}: document {position} doc_id contains whitespace"
            )
        if doc_id in seen:
            raise ContractError(f"{record_id}: duplicate doc_id {doc_id!r}")
        seen.add(doc_id)
        rank = entry.get("rank")
        if not isinstance(rank, int) or isinstance(rank, bool):
            raise ContractError(f"{record_id}: document {position} rank must be an integer")
        if rank != position:
            raise ContractError(
                f"{record_id}: document {position} has rank {rank}; ranks must be "
                f"1..{len(documents)} in order"
            )
    return documents


def make_answer(
    question: Question,
    documents: list[dict[str, Any]],
    *,
    allow_empty: bool = False,
) -> dict[str, Any]:
    """Build one validated output object from ranked documents (rank 1..n given).

    The empty-result policy is pinned: strict by default (``allow_empty=False``
    raises :class:`EmptyResultPolicyError` when ``documents`` is empty);
    permissive mode is an explicit opt-in that records ``"status": "no_match"``.
    """
    validated = _validate_documents(
        question.record_id, documents, allow_empty=allow_empty
    )
    answer: dict[str, Any] = {
        "record_ID": question.record_id,
        "documents": [
            {"doc_id": entry["doc_id"], "rank": entry["rank"]} for entry in validated
        ],
    }
    if not validated:
        answer["status"] = "no_match"
    return answer


def serialize_answer(answer: dict[str, Any]) -> str:
    """Serialize one answer object as a single JSONL line."""
    return json.dumps(answer, ensure_ascii=False, separators=(",", ":"))

"""End-to-end task-contract path: questions JSONL -> retrieval -> answers JSONL.

Closes the P0-2 gap from the 2026-12-30 review: the contract shapes in
:mod:`spark.task_contract` existed, but no operator path read a question file,
ran retrieval, validated the answers and wrote the output. This runner is that
path, and every boundary is fail-closed:

* the whole question file is validated before any retrieval runs (a malformed
  file never reaches the index, per the contract's own promise);
* retrieval always goes through :func:`spark.hybrid.hybrid_search` — the one
  unified path — with the optional segment channel bound to the answer
  database by corpus identity (a mismatched index is refused, never ranked);
* every answered ``doc_id`` is independently proven to exist in the answer
  database before the output is written, so the contract's guarantee that an
  answer references real indexed records is enforced, not assumed;
* the empty-result policy is the pinned contract default: strict (a question
  that matches nothing fails the run) unless ``allow_empty_result`` is
  explicitly passed, which records ``"status": "no_match"``;
* the output file is never overwritten.

No network access and no subprocess execution: the runner is pure SQLite/NNPY
local work, so the full path is runnable inside a ``--network none`` Docker
container once the corpus and (optionally) the index are staged.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from spark.hybrid import hybrid_search
from spark.retrieval import fetch_document
from spark.task_contract import (
    MAX_DOCUMENTS,
    ContractError,
    Question,
    iter_questions,
    make_answer,
    serialize_answer,
)

__all__ = ["run_task"]


def run_task(
    questions: str | Path,
    database: str | Path,
    output: str | Path,
    *,
    segment_index: str | Path | None = None,
    vector_index: str | Path | None = None,
    embed_model: str | Path | None = None,
    rerank_model: str | Path | None = None,
    match_mode: str | None = None,
    limit: int = MAX_DOCUMENTS,
    allow_empty_result: bool = False,
    candidate_depth: int | None = None,
    fusion_k: int = 60,
) -> dict[str, Any]:
    """Run the end-to-end JSONL task path and return a run summary.

    Reads ``questions`` (validated in full before any retrieval), retrieves
    through the unified hybrid path (segment channel when ``segment_index`` is
    given), proves every answered ``doc_id`` exists in ``database``, validates
    each answer through :func:`spark.task_contract.make_answer` and writes the
    answers to ``output`` only after every question has passed. Raises
    :class:`spark.task_contract.ContractError` on any contract violation and
    leaves no output behind on failure.
    """
    output_path = Path(output)
    if output_path.exists():
        raise ContractError(
            f"output file {output_path} already exists; refusing to overwrite"
        )
    db_path = Path(database)
    if not db_path.is_file():
        raise ContractError(
            f"answer database {db_path} is missing or uninitialized; "
            "run 'spark ingest' first"
        )
    if (
        not isinstance(limit, int)
        or isinstance(limit, bool)
        or not 1 <= limit <= MAX_DOCUMENTS
    ):
        raise ContractError(f"limit must be an integer between 1 and {MAX_DOCUMENTS}")

    # Boundary 1: the whole question file is validated before any retrieval.
    with open(questions, encoding="utf-8") as handle:
        validated: list[Question] = list(iter_questions(handle))

    engines: list[str] = []
    answers: list[dict[str, Any]] = []
    no_match = 0
    binding: str | None = None
    for question in validated:
        result = hybrid_search(
            db_path,
            question.info_need,
            limit,
            match_mode=match_mode,
            segment_index=segment_index,
            vector_index=vector_index,
            embed_model=embed_model,
            rerank_model=rerank_model,
            candidate_depth=candidate_depth,
            fusion_k=fusion_k,
        )
        for channel in result["channels_used"]:
            if channel not in engines:
                engines.append(channel)
        binding = result["corpus_binding"]

        # Boundary 2: prove every answered doc_id exists in the answer
        # database before it can enter an answer object.
        ranked: list[dict[str, Any]] = []
        for position, row in enumerate(result["results"], 1):
            doc_id = str(row["pmid"])
            if fetch_document(db_path, doc_id) is None:
                raise ContractError(
                    f"{question.record_id}: answered doc_id {doc_id} does not "
                    "exist in the answer database; refusing to emit the answer"
                )
            ranked.append({"doc_id": doc_id, "rank": position})

        # Boundary 3: the pinned empty-result policy (strict by default).
        answers.append(
            make_answer(question, ranked, allow_empty=allow_empty_result)
        )
        if not ranked:
            no_match += 1

    # Boundary 4: output is written only after every question has passed, so
    # a failed run never leaves a partial answers file behind.
    with open(output_path, "w", encoding="utf-8") as handle:
        for answer in answers:
            handle.write(serialize_answer(answer) + "\n")
        handle.flush()

    return {
        "questions": len(validated),
        "answered": len(answers) - no_match,
        "no_match": no_match,
        "output": str(output_path),
        "engines": engines,
        "allow_empty_result": allow_empty_result,
        "corpus_binding": binding,
    }

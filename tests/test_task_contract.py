"""Phase-0 contract tests: input/output shapes, fail-closed behaviour, round-trips.

These cover the Phase-1 mandatory cases that do not need an index (malformed
input, special characters, duplicates, ordering, the empty-result policy).
Engine-level tests (parity with exhaustive retrieval) live with the segment
index and need a real store.
"""
from __future__ import annotations

import io
import json
import unittest

from spark.task_contract import (
    MAX_DOCUMENTS,
    ContractError,
    EmptyResultPolicyError,
    iter_questions,
    make_answer,
    parse_question_line,
    serialize_answer,
)


def question_line(record_id: str = "q1", info_need: str = "aspirin dosing in children") -> str:
    return json.dumps({"record_ID": record_id, "request": {"info_need": info_need}})


def docs(*ids: str) -> list[dict]:
    return [{"doc_id": doc_id, "rank": rank} for rank, doc_id in enumerate(ids, 1)]


class TestQuestionParsing(unittest.TestCase):
    def test_valid_line_round_trips(self):
        question = parse_question_line(question_line("r-1", "statins and myopathy"))
        self.assertEqual(question.record_id, "r-1")
        self.assertEqual(question.info_need, "statins and myopathy")

    def test_invalid_json_is_refused_with_line_number(self):
        with self.assertRaisesRegex(ContractError, "line 7.*invalid JSON"):
            parse_question_line("{not json", 7)

    def test_non_object_line_is_refused(self):
        with self.assertRaisesRegex(ContractError, "line 1.*JSON object"):
            parse_question_line("[1, 2]", 1)

    def test_missing_or_empty_fields_are_refused(self):
        for line in (
            json.dumps({"request": {"info_need": "x"}}),
            json.dumps({"record_ID": "r", "info_need": "x"}),
            json.dumps({"record_ID": "r", "request": {}}),
            json.dumps({"record_ID": "", "request": {"info_need": "x"}}),
            json.dumps({"record_ID": "r", "request": {"info_need": "  "}}),
            json.dumps({"record_ID": 5, "request": {"info_need": "x"}}),
        ):
            with self.subTest(line=line), self.assertRaises(ContractError):
                parse_question_line(line, 1)

    def test_overlong_fields_are_refused(self):
        with self.assertRaisesRegex(ContractError, "record_ID exceeds"):
            parse_question_line(question_line("r" * 257), 1)
        with self.assertRaisesRegex(ContractError, "info_need exceeds"):
            parse_question_line(question_line("r", "x" * 4097), 1)

    def test_iterator_fails_closed_on_first_bad_line(self):
        stream = io.StringIO(question_line("a") + "\n{broken\n" + question_line("b") + "\n")
        with self.assertRaisesRegex(ContractError, "line 2"):
            list(iter_questions(stream))

    def test_duplicate_record_ids_are_refused(self):
        stream = io.StringIO(question_line("a") + "\n" + question_line("a") + "\n")
        with self.assertRaisesRegex(ContractError, "duplicate record_ID 'a'"):
            list(iter_questions(stream))

    def test_empty_file_is_refused(self):
        with self.assertRaisesRegex(ContractError, "empty"):
            list(iter_questions(io.StringIO("\n\n")))

    def test_blank_lines_are_tolerated(self):
        stream = io.StringIO("\n" + question_line("a") + "\n\n")
        self.assertEqual([q.record_id for q in iter_questions(stream)], ["a"])


class TestContentSafety(unittest.TestCase):
    """The contract treats question text as opaque data; nothing may execute."""

    CASES = [
        " recruited; DROP TABLE pmc_docs;--",
        '{"record_ID": "injected"}',
        "ψυχολογία 한글 العربية שלום",
        "Ω-3 (n-3) & \x0c\x0b control chars",
        "${jndi:lookup://evil}",
        "a\nb\r\nc",
    ]

    def test_special_and_multilingual_text_survives_round_trip(self):
        # info_need is whitespace-stripped by the contract; everything else is
        # preserved byte for byte, so leading/trailing space is the only change.
        for text in self.CASES:
            with self.subTest(text=text[:30]):
                question = parse_question_line(question_line("r", text), 1)
                self.assertEqual(question.info_need, text.strip())
                self.assertEqual(question.info_need.strip(), question.info_need)
                answer = make_answer(question, docs("1234567"))
                restored = json.loads(serialize_answer(answer))
                self.assertEqual(restored["record_ID"], "r")

    def test_embedded_json_is_data_not_structure(self):
        question = parse_question_line(question_line("r", '{"record_ID": "injected"}'), 1)
        answer = make_answer(question, docs("123"))
        self.assertEqual(json.loads(serialize_answer(answer))["record_ID"], "r")


class TestAnswerContract(unittest.TestCase):
    def test_valid_answer_shape(self):
        answer = make_answer(parse_question_line(question_line()), docs("123", "456"))
        self.assertEqual(
            json.loads(serialize_answer(answer)),
            {"record_ID": "q1", "documents": [
                {"doc_id": "123", "rank": 1}, {"doc_id": "456", "rank": 2}]},
        )

    def test_document_bounds(self):
        question = parse_question_line(question_line())
        with self.assertRaisesRegex(ContractError, "exceeds the maximum"):
            make_answer(question, docs(*[str(i) for i in range(MAX_DOCUMENTS + 1)]))
        with self.assertRaisesRegex(ContractError, "documents must be a list"):
            make_answer(question, {"doc_id": "1"})

    def test_duplicate_doc_ids_are_refused(self):
        with self.assertRaisesRegex(ContractError, "duplicate doc_id '123'"):
            make_answer(parse_question_line(question_line()), docs("123", "123"))

    def test_ranks_must_be_contiguous_from_one(self):
        question = parse_question_line(question_line())
        bad = [{"doc_id": "1", "rank": 2}, {"doc_id": "2", "rank": 1}]
        with self.assertRaisesRegex(ContractError, "ranks must be"):
            make_answer(question, bad)
        bad = [{"doc_id": "1", "rank": 1}, {"doc_id": "2", "rank": 3}]
        with self.assertRaisesRegex(ContractError, "ranks must be"):
            make_answer(question, bad)

    def test_doc_id_with_whitespace_is_refused(self):
        with self.assertRaisesRegex(ContractError, "whitespace"):
            make_answer(parse_question_line(question_line()), docs("12 3"))

    def test_empty_result_policy(self):
        question = parse_question_line(question_line())
        # Pinned policy (2026-12-30 review, P0-3): strict is the default —
        # an empty answer is refused, never silently emitted.
        with self.assertRaisesRegex(EmptyResultPolicyError, "empty-result policy"):
            make_answer(question, [])
        # Permissive mode is an explicit opt-in and records "no_match".
        permissive = make_answer(question, [], allow_empty=True)
        self.assertEqual(
            json.loads(serialize_answer(permissive)),
            {"record_ID": "q1", "documents": [], "status": "no_match"},
        )

    def test_non_string_doc_id_is_refused(self):
        with self.assertRaisesRegex(ContractError, "doc_id must be a string"):
            make_answer(parse_question_line(question_line()), [{"doc_id": 123, "rank": 1}])


if __name__ == "__main__":
    unittest.main()

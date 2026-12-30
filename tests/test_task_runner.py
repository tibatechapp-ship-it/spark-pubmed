"""End-to-end tests for the task-contract runner (P0-2, 2026-12-30 review).

Covers the full operator path — validated questions JSONL in, unified hybrid
retrieval (segment channel corpus-bound), validated answers JSONL out — plus
every fail-closed boundary: malformed input, strict empty-result policy,
doc-existence proof, output overwrite refusal, and index/database binding.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from spark.task_contract import EmptyResultPolicyError
from spark.task_runner import run_task

ARTICLES = [
    (8801, "Cardiac rehabilitation outcomes",
     "Exercise therapy improves outcomes after cardiac events."),
    (8802, "Beta-blocker therapy after myocardial infarction",
     "Randomized trial of beta-blocker therapy in cardiac patients."),
    (8803, "Pediatric asthma management",
     "Inhaled corticosteroids for childhood asthma control."),
    (8804, "Diabetes glucose monitoring", None),
]


def _pubmed_bytes() -> bytes:
    parts = []
    for pmid, title, abstract in ARTICLES:
        abstract_xml = (
            f"<Abstract><AbstractText>{abstract}</AbstractText></Abstract>"
            if abstract
            else ""
        )
        parts.append(
            (
                f"<PubmedArticle><MedlineCitation><PMID>{pmid}</PMID><Article>"
                f"<ArticleTitle>{title}</ArticleTitle>{abstract_xml}"
                f"</Article></MedlineCitation></PubmedArticle>"
            ).encode()
        )
    return (
        b'<?xml version="1.0"?><PubmedArticleSet>'
        + b"".join(parts)
        + b"</PubmedArticleSet>"
    )


def _question(record_id: str, info_need: str) -> str:
    return json.dumps({"record_ID": record_id, "request": {"info_need": info_need}})


class TaskRunnerFixture(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.root = Path(self._temporary.name)
        self.database = self.root / "spark.db"
        (self.root / "pubmed.xml").write_bytes(_pubmed_bytes())
        from spark.ingest import ingest_file
        from spark.segment_index import build_segment_index

        ingest_file(self.root / "pubmed.xml", self.database)
        self.index_dir = self.root / "segment-index"
        build_segment_index(self.database, self.index_dir)
        self.questions = self.root / "questions.jsonl"
        self.questions.write_text(
            _question("q1", "cardiac therapy outcomes") + "\n"
            + _question("q2", "asthma corticosteroids children") + "\n",
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        self._temporary.cleanup()

    def _read_answers(self, path: Path) -> list[dict[str, Any]]:
        return [
            json.loads(line)
            for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]


class TestRunTask(TaskRunnerFixture):
    def test_end_to_end_segment_path(self) -> None:
        output = self.root / "answers.jsonl"
        summary = run_task(
            self.questions, self.database, output,
            segment_index=self.index_dir, limit=2,
        )
        answers = self._read_answers(output)
        self.assertEqual(summary["questions"], 2)
        self.assertEqual(summary["answered"], 2)
        self.assertEqual(summary["no_match"], 0)
        self.assertEqual(summary["engines"], ["lexical_segment"])
        self.assertTrue(summary["corpus_binding"])
        self.assertEqual(len(answers), 2)
        by_record = {answer["record_ID"]: answer for answer in answers}
        self.assertIn("8801", [d["doc_id"] for d in by_record["q1"]["documents"]])
        for answer in answers:
            for position, document in enumerate(answer["documents"], 1):
                self.assertEqual(document["rank"], position)
            self.assertNotIn("status", answer)

    def test_doc_ids_exist_in_answer_database(self) -> None:
        output = self.root / "answers.jsonl"
        run_task(self.questions, self.database, output, limit=5)
        from spark.retrieval import fetch_document

        for answer in self._read_answers(output):
            for document in answer["documents"]:
                self.assertIsNotNone(
                    fetch_document(self.database, document["doc_id"])
                )

    def test_fts5_engine_when_no_segment_index(self) -> None:
        output = self.root / "answers.jsonl"
        summary = run_task(self.questions, self.database, output, limit=5)
        self.assertEqual(summary["engines"], ["lexical_fts5"])
        self.assertIsNone(summary["corpus_binding"])
        self.assertEqual(len(self._read_answers(output)), 2)

    def test_strict_empty_result_fails_the_run_without_output(self) -> None:
        questions = self.root / "questions-strict.jsonl"
        questions.write_text(
            _question("q9", "zzzzqqq unmatched") + "\n", encoding="utf-8"
        )
        output = self.root / "answers-strict.jsonl"
        with self.assertRaises(EmptyResultPolicyError):
            run_task(
                questions, self.database, output, segment_index=self.index_dir
            )
        self.assertFalse(output.exists())

    def test_permissive_empty_result_records_no_match(self) -> None:
        questions = self.root / "questions-permissive.jsonl"
        questions.write_text(
            _question("q9", "zzzzqqq unmatched") + "\n", encoding="utf-8"
        )
        output = self.root / "answers-permissive.jsonl"
        summary = run_task(
            questions, self.database, output,
            segment_index=self.index_dir, allow_empty_result=True,
        )
        self.assertEqual(summary["no_match"], 1)
        self.assertEqual(summary["answered"], 0)
        answers = self._read_answers(output)
        self.assertEqual(
            answers,
            [{"record_ID": "q9", "documents": [], "status": "no_match"}],
        )

    def test_malformed_questions_never_reach_retrieval(self) -> None:
        questions = self.root / "questions-bad.jsonl"
        questions.write_text(
            _question("q1", "cardiac") + "\n{broken json\n", encoding="utf-8"
        )
        output = self.root / "answers-bad.jsonl"
        with self.assertRaisesRegex(ValueError, "line 2"):
            run_task(questions, self.database, output, segment_index=self.index_dir)
        self.assertFalse(output.exists())

    def test_duplicate_record_ids_are_refused(self) -> None:
        questions = self.root / "questions-dup.jsonl"
        questions.write_text(
            _question("q1", "cardiac") + "\n" + _question("q1", "asthma") + "\n",
            encoding="utf-8",
        )
        output = self.root / "answers-dup.jsonl"
        with self.assertRaisesRegex(ValueError, "duplicate record_ID"):
            run_task(questions, self.database, output)
        self.assertFalse(output.exists())

    def test_empty_question_file_is_refused(self) -> None:
        questions = self.root / "questions-empty.jsonl"
        questions.write_text("\n\n", encoding="utf-8")
        output = self.root / "answers-empty.jsonl"
        with self.assertRaisesRegex(ValueError, "question file is empty"):
            run_task(questions, self.database, output)
        self.assertFalse(output.exists())

    def test_output_overwrite_is_refused(self) -> None:
        output = self.root / "answers.jsonl"
        output.write_text("previous run\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "refusing to overwrite"):
            run_task(self.questions, self.database, output)
        self.assertEqual(output.read_text(encoding="utf-8"), "previous run\n")

    def test_limit_bounds_are_enforced(self) -> None:
        output = self.root / "answers.jsonl"
        with self.assertRaisesRegex(ValueError, "between 1 and 5"):
            run_task(self.questions, self.database, output, limit=6)
        with self.assertRaisesRegex(ValueError, "between 1 and 5"):
            run_task(self.questions, self.database, output, limit=0)
        self.assertFalse(output.exists())

    def test_missing_database_is_refused(self) -> None:
        output = self.root / "answers.jsonl"
        with self.assertRaisesRegex(ValueError, "missing or uninitialized"):
            run_task(self.questions, self.root / "absent.db", output)

    def test_index_database_binding_mismatch_fails_closed(self) -> None:
        extra = (
            b'<?xml version="1.0"?><PubmedArticleSet>'
            b"<PubmedArticle><MedlineCitation><PMID>8805</PMID><Article>"
            b"<ArticleTitle>Unrelated new oncology report</ArticleTitle>"
            b"</Article></MedlineCitation></PubmedArticle>"
            b"</PubmedArticleSet>"
        )
        (self.root / "pubmed-extra.xml").write_bytes(extra)
        from spark.ingest import ingest_file

        ingest_file(self.root / "pubmed-extra.xml", self.database)
        output = self.root / "answers-mismatch.jsonl"
        with self.assertRaisesRegex(ValueError, "built over corpus"):
            run_task(
                self.questions, self.database, output, segment_index=self.index_dir
            )
        self.assertFalse(output.exists())

    def test_doc_existence_proof_fails_closed_on_unresolvable_hit(self) -> None:
        # Defense-in-depth: even if a channel returned an identifier absent
        # from the database, the runner refuses to emit the answer.
        bogus = {
            "query": "cardiac",
            "limit": 5,
            "channels_used": ["lexical_fts5"],
            "corpus_binding": None,
            "results": [
                {"pmid": "9999999", "title": "phantom", "abstract": ""}
            ],
        }
        output = self.root / "answers-phantom.jsonl"
        with mock.patch("spark.task_runner.hybrid_search", return_value=bogus):
            with self.assertRaisesRegex(ValueError, "does not exist"):
                run_task(
                    self.questions, self.database, output,
                    segment_index=self.index_dir,
                )
        self.assertFalse(output.exists())


class TestTaskRunCli(TaskRunnerFixture):
    """The CLI command runs the same path with the documented exit codes."""

    def _run_cli(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        existing = env.get("PYTHONPATH", "")
        src = str(Path(__file__).resolve().parent.parent / "src")
        env["PYTHONPATH"] = f"{src}{os.pathsep}{existing}" if existing else src
        return subprocess.run(
            [sys.executable, "-m", "spark.cli", *arguments],
            check=False,
            capture_output=True,
            text=True,
            env=env,
        )

    def test_cli_task_run_end_to_end(self) -> None:
        output = self.root / "answers-cli.jsonl"
        result = self._run_cli(
            "task-run",
            "--questions", str(self.questions),
            "--db", str(self.database),
            "--output", str(output),
            "--segment-index", str(self.index_dir),
            "--limit", "2",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        summary = json.loads(result.stdout)
        self.assertEqual(summary["questions"], 2)
        self.assertEqual(summary["answered"], 2)
        self.assertEqual(summary["engines"], ["lexical_segment"])
        answers = self._read_answers(output)
        self.assertEqual(len(answers), 2)

    def test_cli_task_run_strict_failure_is_a_json_error(self) -> None:
        questions = self.root / "questions-strict.jsonl"
        questions.write_text(
            _question("q9", "zzzzqqq unmatched") + "\n", encoding="utf-8"
        )
        output = self.root / "answers-cli-strict.jsonl"
        result = self._run_cli(
            "task-run",
            "--questions", str(questions),
            "--db", str(self.database),
            "--output", str(output),
        )
        self.assertEqual(result.returncode, 1)
        payload = json.loads(result.stderr)
        self.assertIn("empty-result policy", payload["error"])
        self.assertEqual(payload["command"], "task-run")
        self.assertFalse(output.exists())

    def test_cli_task_run_permissive_flag(self) -> None:
        questions = self.root / "questions-permissive.jsonl"
        questions.write_text(
            _question("q9", "zzzzqqq unmatched") + "\n", encoding="utf-8"
        )
        output = self.root / "answers-cli-permissive.jsonl"
        result = self._run_cli(
            "task-run",
            "--questions", str(questions),
            "--db", str(self.database),
            "--output", str(output),
            "--allow-empty-result",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        answers = self._read_answers(output)
        self.assertEqual(
            answers,
            [{"record_ID": "q9", "documents": [], "status": "no_match"}],
        )


if __name__ == "__main__":
    unittest.main()

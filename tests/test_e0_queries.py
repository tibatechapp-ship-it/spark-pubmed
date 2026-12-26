"""Tests for the automated E0 query-set eligibility and leakage validator."""
from __future__ import annotations

import csv
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from spark.e0_queries import EXPECTED_COLUMNS, validate_query_set

STRATA = ["therapy", "diagnosis", "epidemiology", "guidelines", "prognosis", "prevention"]
AUTHORS = ["author-a", "author-b", "author-c"]


def _valid_row(index: int) -> dict[str, str]:
    return {
        "query_id": f"Q{index:03d}",
        "query_text": f"independent pilot need {index} on disease markers and study outcomes",
        "information_need": f"identify records describing marker study {index}",
        "include_criteria": "records reporting the marker outcome in adults",
        "exclude_criteria": "records limited to animal-only populations",
        "topic_stratum": STRATA[index % len(STRATA)],
        "study_design_scope": "observational and interventional studies",
        "author_id": AUTHORS[index % len(AUTHORS)],
        "authored_at_utc": "2026-01-15T10:00:00Z",
        "anchor_pmids_restricted": f"{33100000 + index}",
        "anchor_source_restricted": "manual E-utilities verification in the restricted log",
        "eligibility_status": "eligible",
        "eligibility_reason": "",
    }


def _write(path: Path, rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=EXPECTED_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return path


class TestValidateQuerySet(unittest.TestCase):
    def _valid_file(self, root: Path, count: int = 50) -> Path:
        return _write(root / "queries.csv", [_valid_row(index) for index in range(1, count + 1)])

    def test_valid_full_set_passes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report = validate_query_set(self._valid_file(Path(directory)))
            self.assertTrue(report["ok"], report["failures"])
            self.assertEqual(report["eligible_count"], 50)
            self.assertEqual(report["row_count"], 50)
            self.assertGreaterEqual(len(report["topic_strata"]), 4)
            self.assertEqual(report["failures"], [])

    def test_target_count_mismatch_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            report = validate_query_set(self._valid_file(Path(directory), count=49))
            self.assertFalse(report["ok"])
            self.assertIn(
                "eligible_query_count", {item["check"] for item in report["failures"]}
            )

    def test_duplicate_query_ids_fail(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            rows = [_valid_row(index) for index in range(1, 51)]
            rows[4]["query_id"] = rows[3]["query_id"]
            report = validate_query_set(_write(Path(directory) / "q.csv", rows))
            self.assertFalse(report["ok"])
            self.assertIn("query_id", {item["check"] for item in report["failures"]})

    def test_identifier_leakage_into_query_text_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            rows = [_valid_row(index) for index in range(1, 51)]
            rows[0]["query_text"] += " as described by 10.1234/journal.2026"
            rows[1]["query_text"] += " see https://example.org/x"
            rows[2]["query_text"] += " record 12345678"
            report = validate_query_set(_write(Path(directory) / "q.csv", rows))
            self.assertFalse(report["ok"])
            leakage = {item["detail"] for item in report["failures"]
                       if item["check"] == "query_text_leakage"}
            self.assertTrue(any("DOI" in detail for detail in leakage))
            self.assertTrue(any("URL" in detail for detail in leakage))
            self.assertTrue(any("PMID-like" in detail for detail in leakage))

    def test_missing_anchor_blocks_eligible_rows(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            rows = [_valid_row(index) for index in range(1, 51)]
            rows[9]["anchor_pmids_restricted"] = ""
            report = validate_query_set(_write(Path(directory) / "q.csv", rows))
            self.assertFalse(report["ok"])
            self.assertIn(
                "anchor_pmids_restricted", {item["check"] for item in report["failures"]}
            )

    def test_non_utc_timestamps_fail(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            rows = [_valid_row(index) for index in range(1, 51)]
            rows[0]["authored_at_utc"] = "2026-01-15T10:00:00"
            rows[1]["authored_at_utc"] = "2026-01-15T12:00:00+02:00"
            report = validate_query_set(_write(Path(directory) / "q.csv", rows))
            self.assertFalse(report["ok"])
            self.assertEqual(
                {item["check"] for item in report["failures"]} - {"eligible_query_count"},
                {"authored_at_utc"},
            )

    def test_rejected_rows_require_a_reason(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            rows = [_valid_row(index) for index in range(1, 51)]
            rows[7]["eligibility_status"] = "rejected"
            report = validate_query_set(_write(Path(directory) / "q.csv", rows))
            self.assertFalse(report["ok"])
            self.assertIn(
                "eligibility_reason", {item["check"] for item in report["failures"]}
            )

    def test_duplicate_query_wording_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            rows = [_valid_row(index) for index in range(1, 51)]
            rows[6]["query_text"] = rows[5]["query_text"]
            report = validate_query_set(_write(Path(directory) / "q.csv", rows))
            self.assertFalse(report["ok"])
            self.assertIn("query_text", {item["check"] for item in report["failures"]})

    def test_stratum_concentration_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            rows = [_valid_row(index) for index in range(1, 51)]
            for row in rows:
                row["topic_stratum"] = "therapy"
            report = validate_query_set(_write(Path(directory) / "q.csv", rows))
            self.assertFalse(report["ok"])
            self.assertIn(
                "topic_stratum_coverage", {item["check"] for item in report["failures"]}
            )

    def test_template_header_mismatch_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "q.csv"
            path.write_text("query_id,query_text\nQ1,need\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "template"):
                validate_query_set(path)

    def test_missing_file_fails_closed(self) -> None:
        with self.assertRaisesRegex(ValueError, "not found"):
            validate_query_set(Path("no-such-file.csv"))

    def test_cli_exit_codes_follow_the_contract(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            good = self._valid_file(root)
            passed = subprocess.run(
                [sys.executable, "-m", "spark.cli", "validate-e0", str(good)],
                check=False,
                capture_output=True,
                text=True,
            )
            self.assertEqual(passed.returncode, 0, passed.stderr)
            self.assertTrue(json.loads(passed.stdout)["ok"])

            rows = [_valid_row(index) for index in range(1, 51)]
            rows[0]["query_text"] += " see 10.1234/journal.2026"
            leaked = _write(root / "leaked.csv", rows)
            failed = subprocess.run(
                [sys.executable, "-m", "spark.cli", "validate-e0", str(leaked)],
                check=False,
                capture_output=True,
                text=True,
            )
            self.assertEqual(failed.returncode, 1)
            self.assertFalse(json.loads(failed.stdout)["ok"])
            self.assertNotIn("Traceback", failed.stderr)


if __name__ == "__main__":
    unittest.main()

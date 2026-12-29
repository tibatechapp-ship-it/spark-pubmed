"""Tests for the automated E0 judgments validator."""
from __future__ import annotations

import csv
import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from spark.e0_queries import EXPECTED_COLUMNS, JUDGMENT_COLUMNS, validate_e0_judgments

CHECKSUM = hashlib.sha256(b"x").hexdigest()


def _query_rows(count: int = 50) -> list[dict[str, str]]:
    strata = ["therapy", "diagnosis", "epidemiology", "guidelines", "prognosis",
              "prevention", "harms", "mechanism", "pharmacology", "populations"]
    rows = []
    for index in range(1, count + 1):
        rows.append({
            "query_id": f"Q{index:03d}",
            "query_text": f"independent pilot need {index} on disease markers and study outcomes",
            "information_need": f"identify records describing marker study {index}",
            "include_criteria": "records reporting the marker outcome in adults",
            "exclude_criteria": "records limited to animal-only populations",
            "topic_stratum": strata[index % len(strata)],
            "study_design_scope": "observational and interventional studies",
            "author_id": "author-a",
            "authored_at_utc": "2026-01-15T10:00:00Z",
            "anchor_pmids_restricted": f"{33100000 + index}",
            "anchor_source_restricted": "manual E-utilities verification",
            "eligibility_status": "eligible",
            "eligibility_reason": "",
        })
    return rows


def _judgment_row(query_id: str, pmid: str, *, initial: str = "R",
                  second: str | None = None, adjudication: str | None = None,
                  adjudicator: str = "adjudicator-x", checksum: str = CHECKSUM,
                  blind: str | None = None) -> dict[str, str]:
    second = initial if second is None else second
    if initial != second and adjudication is None:
        adjudication = "R"
    return {
        "query_id": query_id,
        "pmid": pmid,
        "blind_record_id": blind or f"B-{query_id}-{pmid}",
        "assessor_id": "assessor-01",
        "initial_label": initial,
        "initial_rationale": "meets the inclusion criteria",
        "judged_at_utc": "2026-01-16T09:00:00Z",
        "second_assessor_label": second,
        "second_assessor_rationale": "independent re-review of the record metadata",
        "adjudication_label": adjudication or "",
        "adjudicator_id": adjudicator if adjudication else "",
        "adjudication_rationale": "resolved after full abstract review" if adjudication else "",
        "system_run_ids_restricted": "",
        "pool_ranks_restricted": "",
        "record_metadata_checksum": checksum,
    }


def _write_queries(path: Path, rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=EXPECTED_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return path


def _write_judgments(path: Path, rows: list[dict[str, str]]) -> Path:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=JUDGMENT_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return path


def _healthy_set(root: Path, count: int = 50) -> tuple[Path, Path]:
    queries = _write_queries(root / "queries.csv", _query_rows(count))
    rows = []
    for index in range(1, count + 1):
        rows.append(_judgment_row(f"Q{index:03d}", str(33100000 + index)))
        rows.append(_judgment_row(f"Q{index:03d}", str(33110000 + index),
                                  blind=f"B-alt-{index}"))
    judgments = _write_judgments(root / "judgments.csv", rows)
    return queries, judgments


class TestValidateE0Judgments(unittest.TestCase):
    def test_valid_full_set_passes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            queries, judgments = _healthy_set(Path(directory))
            report = validate_e0_judgments(judgments, queries)
            self.assertTrue(report["ok"], report["failures"])
            self.assertEqual(report["row_count"], 100)
            self.assertEqual(report["eligible_query_count"], 50)
            self.assertEqual(report["final_label_distribution"]["R"], 100)
            self.assertEqual(report["failures"], [])

    def test_header_mismatch_raises(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            queries, judgments = _healthy_set(Path(directory))
            broken = _write_judgments(
                Path(directory) / "broken.csv",
                [{k: v for k, v in row.items() if k != "assessor_id"}
                 for row in csv.DictReader(judgments.open(newline="", encoding="utf-8"))])
            broken.write_text(broken.read_text().replace("query_id,pmid,", "query_id,"))
            with self.assertRaises(ValueError):
                validate_e0_judgments(broken, queries)

    def test_duplicate_pair_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            queries, judgments = _healthy_set(Path(directory))
            rows = list(csv.DictReader(judgments.open(newline="", encoding="utf-8")))
            rows.append(dict(rows[0]))
            report = validate_e0_judgments(_write_judgments(
                Path(directory) / "dup.csv", rows), queries)
            self.assertFalse(report["ok"])
            self.assertTrue(any(f["check"] == "query_id/pmid" for f in report["failures"]))

    def test_missing_adjudication_on_disagreement_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            queries, judgments = _healthy_set(Path(directory))
            rows = list(csv.DictReader(judgments.open(newline="", encoding="utf-8")))
            rows[0]["initial_label"] = "U"
            rows[0]["adjudication_label"] = ""
            report = validate_e0_judgments(_write_judgments(
                Path(directory) / "noadj.csv", rows), queries)
            self.assertFalse(report["ok"])
            self.assertTrue(any(f["check"] == "adjudication_label" for f in report["failures"]))

    def test_adjudication_on_agreement_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            queries, judgments = _healthy_set(Path(directory))
            rows = list(csv.DictReader(judgments.open(newline="", encoding="utf-8")))
            rows[0]["adjudication_label"] = "R"
            report = validate_e0_judgments(_write_judgments(
                Path(directory) / "extra.csv", rows), queries)
            self.assertFalse(report["ok"])

    def test_query_without_relevant_record_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            queries, judgments = _healthy_set(Path(directory))
            rows = list(csv.DictReader(judgments.open(newline="", encoding="utf-8")))
            for row in rows:
                if row["query_id"] == "Q007":
                    row["initial_label"] = "U"
                    row["second_assessor_label"] = "U"
                    row["adjudication_label"] = ""
            report = validate_e0_judgments(_write_judgments(
                Path(directory) / "zero.csv", rows), queries)
            self.assertFalse(report["ok"])
            self.assertTrue(any(f["check"] == "relevant_coverage"
                                for f in report["failures"]))

    def test_unknown_query_id_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            queries, judgments = _healthy_set(Path(directory))
            rows = list(csv.DictReader(judgments.open(newline="", encoding="utf-8")))
            rows[0]["query_id"] = "Q999"
            report = validate_e0_judgments(_write_judgments(
                Path(directory) / "unknown.csv", rows), queries)
            self.assertFalse(report["ok"])
            self.assertTrue(any(f["check"] == "query_id" for f in report["failures"]))

    def test_bad_checksum_fails(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            queries, judgments = _healthy_set(Path(directory))
            rows = list(csv.DictReader(judgments.open(newline="", encoding="utf-8")))
            rows[0]["record_metadata_checksum"] = "not-a-hash"
            report = validate_e0_judgments(_write_judgments(
                Path(directory) / "hash.csv", rows), queries)
            self.assertFalse(report["ok"])
            self.assertTrue(any(f["check"] == "record_metadata_checksum"
                                for f in report["failures"]))

    def test_cli_exit_codes_follow_the_contract(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            queries, judgments = _healthy_set(Path(directory))
            passed = subprocess.run(
                [sys.executable, "-m", "spark.cli", "validate-e0-judgments",
                 str(judgments), "--queries", str(queries)],
                check=False, capture_output=True, text=True,
                env={
                    "PATH": "/usr/bin:/bin",
                    "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src"),
                },
            )
            self.assertEqual(passed.returncode, 0, passed.stderr)
            self.assertTrue(json.loads(passed.stdout)["ok"])

            rows = list(csv.DictReader(judgments.open(newline="", encoding="utf-8")))
            rows[0]["record_metadata_checksum"] = "zz"
            failed = subprocess.run(
                [sys.executable, "-m", "spark.cli", "validate-e0-judgments",
                 str(_write_judgments(Path(directory) / "bad.csv", rows)),
                 "--queries", str(queries)],
                check=False, capture_output=True, text=True,
                env={
                    "PATH": "/usr/bin:/bin",
                    "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src"),
                },
            )
            self.assertEqual(failed.returncode, 1)
            self.assertFalse(json.loads(failed.stdout)["ok"])
            self.assertNotIn("Traceback", failed.stderr)


if __name__ == "__main__":
    unittest.main()

"""Tests for the SPARK command-line entry point."""
from __future__ import annotations

import json
import subprocess
import sys
import unittest


class TestCli(unittest.TestCase):
    def test_version_command(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "spark.cli", "--version"],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("spark 0.1.0.dev0", result.stdout)

    def test_help_lists_python_core_commands(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "spark.cli", "--help"],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("ingest", result.stdout)
        self.assertIn("verify-evidence", result.stdout)
        self.assertIn("capsule", result.stdout)

    def test_capsule_create_and_verify_commands(self) -> None:
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "source.xml").write_text("<source/>", encoding="utf-8")
            created = subprocess.run(
                [sys.executable, "-m", "spark.cli", "capsule", "create",
                 "--input", "source.xml", "--output", "run.capsule.json",
                 "--config-json", '{"channel":"lexical"}'],
                cwd=root, check=False, capture_output=True, text=True,
            )
            self.assertEqual(created.returncode, 0, created.stderr)
            verified = subprocess.run(
                [sys.executable, "-m", "spark.cli", "capsule", "verify", "run.capsule.json"],
                cwd=root, check=False, capture_output=True, text=True,
            )
            self.assertEqual(verified.returncode, 0, verified.stderr)
            self.assertTrue(json.loads(verified.stdout)["valid"])

    def test_command_failure_exits_nonzero_with_json_error(self) -> None:
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as directory:
            missing = Path(directory) / "missing.xml"
            failed = subprocess.run(
                [sys.executable, "-m", "spark.cli", "ingest", str(missing),
                 "--db", str(Path(directory) / "out.db")],
                check=False, capture_output=True, text=True,
            )
            self.assertEqual(failed.returncode, 1)
            payload = json.loads(failed.stderr)
            self.assertEqual(payload["command"], "ingest")
            self.assertTrue(payload["error"])
            self.assertNotIn("Traceback", failed.stderr)

    def test_search_without_mesh_index_fails_cleanly(self) -> None:
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as directory:
            database = Path(directory) / "empty.db"
            failed = subprocess.run(
                [sys.executable, "-m", "spark.cli", "search", "heart",
                 "--db", str(database), "--mesh-expand"],
                check=False, capture_output=True, text=True,
            )
            self.assertEqual(failed.returncode, 1)
            self.assertIn("MeSH index not found", failed.stderr)

    def test_evaluate_command_reports_frozen_metrics(self) -> None:
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            rankings = root / "rankings.json"
            judgments = root / "judgments.json"
            rankings.write_text(json.dumps({"q1": ["111", "222", "333"]}), encoding="utf-8")
            judgments.write_text(
                json.dumps({"q1": {"111": "N", "222": "R", "333": "N"}}), encoding="utf-8"
            )
            result = subprocess.run(
                [sys.executable, "-m", "spark.cli", "evaluate",
                 "--rankings", str(rankings), "--judgments", str(judgments)],
                check=False, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            payload = json.loads(result.stdout)
            self.assertAlmostEqual(payload["mrr"], 0.5)
            self.assertAlmostEqual(payload["pooled_recall"], 1.0)

    def test_python_dash_m_spark_entry_point(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "spark", "--version"],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("spark 0.1.0.dev0", result.stdout)

    def test_pubmed_search_help_is_registered(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "spark.cli", "pubmed-search", "--help"],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("--limit", result.stdout)


if __name__ == "__main__":
    unittest.main()

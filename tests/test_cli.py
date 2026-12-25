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


if __name__ == "__main__":
    unittest.main()

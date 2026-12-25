"""Tests for the SPARK command-line entry point."""
from __future__ import annotations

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


if __name__ == "__main__":
    unittest.main()

"""Tests for the initial command-line scaffold."""

from __future__ import annotations

import subprocess
import sys
import unittest


class TestCli(unittest.TestCase):
    def test_version_command(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "spark_pubmed.cli", "--version"],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("spark 0.0.0.dev0", result.stdout)


if __name__ == "__main__":
    unittest.main()

"""Tests for the SPARK command-line entry point."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import unittest
from pathlib import Path

_SRC_PATH = str(Path(__file__).resolve().parent.parent / "src")


def _cli_env() -> dict[str, str]:
    env = os.environ.copy()
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{_SRC_PATH}{os.pathsep}{existing}" if existing else _SRC_PATH
    return env


class TestCli(unittest.TestCase):
    def test_version_command(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "spark.cli", "--version"],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("spark 0.1.0", result.stdout)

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
                cwd=root, env=_cli_env(), check=False, capture_output=True, text=True,
            )
            self.assertEqual(created.returncode, 0, created.stderr)
            verified = subprocess.run(
                [sys.executable, "-m", "spark.cli", "capsule", "verify", "run.capsule.json"],
                cwd=root, env=_cli_env(), check=False, capture_output=True, text=True,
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

    def test_search_match_modes_default_or_and_explicit_and_narrow(self) -> None:
        import tempfile
        from pathlib import Path

        xml = (
            '<?xml version="1.0"?><PubmedArticleSet>'
            "<PubmedArticle><MedlineCitation><PMID>101</PMID><Article>"
            "<ArticleTitle>Corticosteroids in severe pneumonia</ArticleTitle>"
            "<Abstract><AbstractText>Mortality fell in hospitalised adults."
            "</AbstractText></Abstract>"
            "</Article></MedlineCitation></PubmedArticle>"
            "<PubmedArticle><MedlineCitation><PMID>202</PMID><Article>"
            "<ArticleTitle>Mortality trends in cardiology</ArticleTitle>"
            "<Abstract><AbstractText>Registry data for hospitalised adults."
            "</AbstractText></Abstract>"
            "</Article></MedlineCitation></PubmedArticle>"
            "</PubmedArticleSet>"
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, database = root / "baseline.xml", root / "index.db"
            source.write_text(xml, encoding="utf-8")
            ingested = subprocess.run(
                [sys.executable, "-m", "spark.cli", "ingest", "--legacy", str(source),
                 "--db", str(database)],
                check=False, capture_output=True, text=True,
            )
            self.assertEqual(ingested.returncode, 0, ingested.stderr)

            def run_search(*extra: str):
                result = subprocess.run(
                    [sys.executable, "-m", "spark.cli", "search",
                     "corticosteroids registry", "--db", str(database), *extra],
                    check=False, capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                return json.loads(result.stdout)

            # default is the adopted E1 OR policy (ADR-0004)
            self.assertEqual({row["pmid"] for row in run_search()}, {"101", "202"})
            # explicit strict AND reproduces the frozen baseline (empty here)
            self.assertEqual(run_search("--match-mode", "and"), [])
            narrow = subprocess.run(
                [sys.executable, "-m", "spark.cli", "search",
                 "does corticosteroids", "--db", str(database),
                 "--match-mode", "narrow"],
                check=False, capture_output=True, text=True,
            )
            self.assertEqual(narrow.returncode, 0, narrow.stderr)
            self.assertEqual(
                [row["pmid"] for row in json.loads(narrow.stdout)], ["101"]
            )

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
            self.assertAlmostEqual(payload["macro_recall"], 1.0)
            self.assertAlmostEqual(payload["pooled_recall"], 1.0)

    def test_python_dash_m_spark_entry_point(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "spark", "--version"],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("spark 0.1.0", result.stdout)

    def test_pubmed_search_help_is_registered(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "spark.cli", "pubmed-search", "--help"],
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("--limit", result.stdout)


    def test_update_help_is_registered(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "spark.cli", "update", "--help"],
            check=False, capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0)
        self.assertIn("--store", result.stdout)
        self.assertIn("--update-start", result.stdout)

    def test_update_command_runs_the_coordinator_end_to_end(self) -> None:
        import gzip
        import tempfile
        from pathlib import Path

        baseline_xml = (
            b'<?xml version="1.0"?>\n<PubmedArticleSet>\n'
            b'  <PubmedArticle>\n    <MedlineCitation>\n      <PMID>111</PMID>\n'
            b"      <Article><ArticleTitle>Heart failure treatment</ArticleTitle>\n"
            b"      <Abstract><AbstractText>Patients received therapy.</AbstractText>"
            b"</Abstract></Article>\n    </MedlineCitation>\n"
            b'    <PubmedData><ArticleIdList>'
            b'<ArticleId IdType="doi">10.1/111</ArticleId></ArticleIdList></PubmedData>\n'
            b"  </PubmedArticle>\n</PubmedArticleSet>\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            baseline = root / "pubmed25n0001.xml.gz"
            with gzip.open(baseline, "wb") as stream:
                stream.write(baseline_xml)
            result = subprocess.run(
                [sys.executable, "-m", "spark.cli", "update", str(baseline),
                 "--store", str(root / "store")],
                check=False, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            payload = json.loads(result.stdout)
            self.assertTrue(payload["promoted"])
            self.assertEqual(payload["generation"], "000001")
            self.assertEqual(payload["docs_count"], 1)
            self.assertTrue(payload["validation"]["ok"])

    def test_update_command_rejects_malformed_update_start(self) -> None:
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as directory:
            failed = subprocess.run(
                [sys.executable, "-m", "spark.cli", "update", "x.xml.gz",
                 "--store", str(Path(directory) / "store"),
                 "--update-start", "bogus"],
                check=False, capture_output=True, text=True,
            )
            self.assertEqual(failed.returncode, 1)
            self.assertIn("--update-start", failed.stderr)

    def test_capsule_verify_exit_codes_follow_validation_findings(self) -> None:
        import tempfile
        from pathlib import Path

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "source.xml").write_text("<source/>", encoding="utf-8")
            created = subprocess.run(
                [sys.executable, "-m", "spark.cli", "capsule", "create",
                 "--input", "source.xml", "--output", "caps/run.capsule.json"],
                cwd=root, env=_cli_env(), check=False, capture_output=True, text=True,
            )
            self.assertEqual(created.returncode, 0, created.stderr)
            # The sibling input escapes the manifest directory by default.
            escaped = subprocess.run(
                [sys.executable, "-m", "spark.cli", "capsule", "verify",
                 "caps/run.capsule.json"],
                cwd=root, env=_cli_env(), check=False, capture_output=True, text=True,
            )
            self.assertEqual(escaped.returncode, 1)
            self.assertFalse(json.loads(escaped.stdout)["valid"])
            unlocked = subprocess.run(
                [sys.executable, "-m", "spark.cli", "capsule", "verify",
                 "caps/run.capsule.json", "--allow-outside-paths"],
                cwd=root, env=_cli_env(), check=False, capture_output=True, text=True,
            )
            self.assertEqual(unlocked.returncode, 0, unlocked.stderr)
            self.assertTrue(json.loads(unlocked.stdout)["valid"])


if __name__ == "__main__":
    unittest.main()

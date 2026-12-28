"""Tests for the TREC-compatible evaluation harness.

The metric expectations are hand-computed from the trec_eval convention
(linear gain, ``log2`` discount) that was cross-checked empirically
against ``ir-measures`` 0.4.3 during development; the cross-check test
re-verifies that agreement whenever the optional package is installed.
"""
from __future__ import annotations

import importlib.util
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from spark.eval_harness import (
    crosscheck_with_ir_measures,
    evaluate_trec_run,
    freeze_evaluation_manifest,
    load_cds_topics,
    load_trec_qrels,
    read_trec_runfile,
    topic_query,
    write_json,
    write_trec_runfile,
)
from spark.provenance import sha256_file

HAS_IR_MEASURES = importlib.util.find_spec("ir_measures") is not None

QRELS_TEXT = """# TREC qrels fixture
q1 0 d1 2
q1 0 d2 1
q1 0 d3 0

q2 0 d1 1
q2 0 d2 2
q2 0 d3 1
"""

TOPICS_XML = """<?xml version="1.0"?>
<topics task="treatment">
  <topic type="treatment">
    <number>2016-01</number>
    <disease>breast cancer</disease>
    <gene>BRCA1</gene>
    <demographic>adult</demographic>
  </topic>
  <topic type="diagnosis">
    <number>2016-02</number>
    <disease>melanoma</disease>
  </topic>
</topics>
"""

RANKINGS = {
    "q1": ["d1", "d4", "d2", "d3"],
    "q2": ["d3", "d2", "d1"],
}


class TestLoaders(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)

    def _write(self, name: str, text: str) -> Path:
        path = self.root / name
        path.write_text(text, encoding="utf-8")
        return path

    def test_qrels_skips_comments_and_blank_lines(self) -> None:
        qrels = load_trec_qrels(self._write("qrels.txt", QRELS_TEXT))
        self.assertEqual(set(qrels), {"q1", "q2"})
        self.assertEqual(qrels["q1"], {"d1": 2, "d2": 1, "d3": 0})

    def test_qrels_rejects_malformed_and_negative(self) -> None:
        with self.assertRaises(ValueError):
            load_trec_qrels(self._write("bad.txt", "q1 0 d1 2\nshort line\n"))
        with self.assertRaises(ValueError):
            load_trec_qrels(self._write("neg.txt", "q1 0 d1 -1\n"))
        with self.assertRaises(ValueError):
            load_trec_qrels(self._write("empty.txt", "# only a comment\n"))

    def test_qrels_conflicting_grades_are_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "conflicting grade 1 for q1/d1"):
            load_trec_qrels(self._write("conflict.txt", "q1 0 d1 2\nq1 0 d1 1\n"))

    def test_qrels_duplicate_identical_lines_are_tolerated(self) -> None:
        qrels = load_trec_qrels(self._write("dup.txt", "q1 0 d1 2\nq1 0 d1 2\n"))
        self.assertEqual(qrels["q1"], {"d1": 2})

    def test_cds_topics_parse(self) -> None:
        topics = load_cds_topics(self._write("topics.xml", TOPICS_XML))
        self.assertEqual(len(topics), 2)
        self.assertEqual(topics[0]["number"], "2016-01")
        self.assertEqual(topics[0]["type"], "treatment")
        self.assertEqual(topic_query(topics[0]), "breast cancer BRCA1 adult")
        self.assertEqual(topic_query(topics[1]), "melanoma")

    def test_topics_without_elements_rejected(self) -> None:
        with self.assertRaises(ValueError):
            load_cds_topics(self._write("empty.xml", "<topics></topics>"))


class TestRunfile(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)

    def test_round_trip_preserves_order(self) -> None:
        path = write_trec_runfile(self.root / "run.trec", "demo", RANKINGS)
        text = path.read_text(encoding="utf-8")
        self.assertIn("q1 Q0 d1 1 -1 demo", text)
        self.assertEqual(read_trec_runfile(path), RANKINGS)

    def test_depth_truncates(self) -> None:
        path = write_trec_runfile(self.root / "run.trec", "demo", {"q1": list("abcde")})
        self.assertEqual(read_trec_runfile(path, depth=3), {"q1": ["a", "b", "c"]})

    def test_malformed_lines_rejected(self) -> None:
        path = self.root / "bad.trec"
        path.write_text("q1 Q0 d1 1 -1 demo\nq1 XX d2 2 -2 demo\n", encoding="utf-8")
        with self.assertRaises(ValueError):
            read_trec_runfile(path)
        dup = self.root / "dup.trec"
        dup.write_text("q1 Q0 d1 1 -1 demo\nq1 Q0 d1 2 -2 demo\n", encoding="utf-8")
        with self.assertRaises(ValueError):
            read_trec_runfile(dup)


class TestMetrics(unittest.TestCase):
    def test_hand_computed_single_query(self) -> None:
        qrels = {"q1": {"d1": 2, "d2": 1, "d3": 0}}
        result = evaluate_trec_run({"q1": ["d1", "d4", "d2", "d3"]}, qrels)
        # DCG = 2/log2(2) + 1/log2(4) = 2.5; IDCG = 2/log2(2) + 1/log2(3)
        import math

        expected = 2.5 / (2 / math.log2(2) + 1 / math.log2(3))
        self.assertAlmostEqual(result["ndcg@10"], expected, places=6)
        self.assertAlmostEqual(result["mrr@10"], 1.0)
        self.assertAlmostEqual(result["p@5"], 2 / 5)
        self.assertAlmostEqual(result["recall@100"], 1.0)

    def test_aggregate_matches_ir_measures_probe_values(self) -> None:
        qrels = load_trec_qrels_from_text(QRELS_TEXT)
        result = evaluate_trec_run(RANKINGS, qrels)
        self.assertAlmostEqual(result["ndcg@10"], 0.9161778, places=6)
        self.assertEqual(result["query_count"], 2)

    def test_strict_validation(self) -> None:
        qrels = {"q1": {"d1": 1}}
        with self.assertRaises(ValueError):
            evaluate_trec_run({"q2": ["d1"]}, qrels)  # query sets differ
        with self.assertRaises(ValueError):
            evaluate_trec_run({"q1": ["d1", "d1"]}, qrels)  # duplicate docno
        with self.assertRaises(ValueError):
            evaluate_trec_run({"q1": ["d9"]}, {"q1": {"d1": 0}})  # no positive grade


def load_trec_qrels_from_text(text: str) -> dict[str, dict[str, int]]:
    qrels: dict[str, dict[str, int]] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        query_id, _iteration, docno, grade = line.split()
        qrels.setdefault(query_id, {})[docno] = int(grade)
    return qrels


@unittest.skipUnless(HAS_IR_MEASURES, "ir-measures optional extra not installed")
class TestIrMeasuresCrossCheck(unittest.TestCase):
    def test_implementations_agree(self) -> None:
        qrels = load_trec_qrels_from_text(QRELS_TEXT)
        report = crosscheck_with_ir_measures(RANKINGS, qrels)
        self.assertIsNotNone(report)
        self.assertTrue(report["match"], report)
        self.assertAlmostEqual(report["spark"], report["ir_measures"], places=9)


class TestFreezeManifest(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)

    def test_hashes_and_sizes(self) -> None:
        file = self.root / "run.trec"
        file.write_text("q1 Q0 d1 1 -1 demo\n", encoding="utf-8")
        manifest = freeze_evaluation_manifest({"runfile": file}, extra={"run": "demo"})
        entry = manifest["artifacts"]["runfile"]
        self.assertEqual(entry["sha256"], sha256_file(file))
        self.assertEqual(entry["size_bytes"], file.stat().st_size)
        self.assertEqual(manifest["run"], "demo")
        self.assertIn("created_utc", manifest)

    def test_missing_artifact_rejected(self) -> None:
        with self.assertRaises(ValueError):
            freeze_evaluation_manifest({"qrels": self.root / "missing.txt"})

    def test_write_json_round_trip(self) -> None:
        path = write_json(self.root / "m.json", {"a": 1, "b": "نص"})
        self.assertEqual(json.loads(path.read_text(encoding="utf-8")), {"a": 1, "b": "نص"})


class TestEvaluateTrecCli(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self._temporary.cleanup)
        self.root = Path(self._temporary.name)

    def test_runfile_mode_scores_and_freezes(self) -> None:
        qrels = self.root / "qrels.txt"
        qrels.write_text(QRELS_TEXT, encoding="utf-8")
        runfile = write_trec_runfile(self.root / "run.trec", "demo", RANKINGS)
        out_dir = self.root / "out"
        result = subprocess.run(
            [
                sys.executable, "-m", "spark.cli", "evaluate-trec",
                "--runfile", str(runfile), "--qrels", str(qrels),
                "--output-dir", str(out_dir),
            ],
            check=False, capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertAlmostEqual(payload["ndcg@10"], 0.9161778, places=6)
        self.assertTrue((out_dir / "metrics.json").is_file())
        manifest = json.loads((out_dir / "freeze_manifest.json").read_text(encoding="utf-8"))
        self.assertIn("runfile", manifest["artifacts"])
        self.assertIn("qrels", manifest["artifacts"])

    def test_db_topics_mode_generates_runfile(self) -> None:
        import gzip

        xml = (
            '<?xml version="1.0"?>\n<PubmedArticleSet>\n'
            '  <PubmedArticle><MedlineCitation><PMID>111</PMID>'
            "<Article><ArticleTitle>breast cancer BRCA1 adult study</ArticleTitle>"
            "<Abstract><AbstractText>Oncology cohort.</AbstractText></Abstract>"
            "</Article></MedlineCitation></PubmedArticle>\n"
            '  <PubmedArticle><MedlineCitation><PMID>222</PMID>'
            "<Article><ArticleTitle>melanoma diagnosis marker</ArticleTitle>"
            "<Abstract><AbstractText>Dermatology cohort.</AbstractText></Abstract>"
            "</Article></MedlineCitation></PubmedArticle>\n"
            "</PubmedArticleSet>\n"
        )
        gz = self.root / "pubmed25n0001.xml.gz"
        with gzip.open(gz, "wb") as stream:
            stream.write(xml.encode("utf-8"))
        db = self.root / "index.db"
        ingest_result = subprocess.run(
            [sys.executable, "-m", "spark.cli", "ingest", str(gz), "--db", str(db), "--legacy"],
            check=False, capture_output=True, text=True,
        )
        self.assertEqual(ingest_result.returncode, 0, ingest_result.stderr)
        topics = self.root / "topics.xml"
        topics.write_text(TOPICS_XML, encoding="utf-8")
        qrels = self.root / "qrels.txt"
        qrels.write_text(
            "2016-01 0 111 2\n2016-02 0 222 1\n", encoding="utf-8"
        )
        out_dir = self.root / "out"
        result = subprocess.run(
            [
                sys.executable, "-m", "spark.cli", "evaluate-trec",
                "--db", str(db), "--topics", str(topics), "--qrels", str(qrels),
                "--limit", "10", "--output-dir", str(out_dir),
            ],
            check=False, capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        payload = json.loads(result.stdout)
        self.assertAlmostEqual(payload["ndcg@10"], 1.0, places=6)
        self.assertTrue((out_dir / "runfile.trec").is_file())
        connection = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            count = connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(count, 2)


if __name__ == "__main__":
    unittest.main()

"""Regression tests for the 2026-12-29 comprehensive engineering audit fixes."""
from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from spark.api_server import create_server
from spark.eval_harness import load_cds_topics
from spark.evaluation import compare_runs, evaluate_run
from spark.ingest import ingest_file
from spark.judgment_policies import evaluate_policy
from spark.retrieval import search
from spark.segment_index import SegmentIndex, build_segment_index


def _build_pubmed_xml(path: Path, count: int, *, common_term: str = "cardiology") -> Path:
    parts = ['<?xml version="1.0" encoding="utf-8"?><PubmedArticleSet>']
    for idx in range(1, count + 1):
        extra = "biomarker" if idx % 3 == 0 else "therapy"
        if idx % 17 == 0:
            extra += " rareterm"
        parts.append(
            f"<PubmedArticle><MedlineCitation><PMID>{idx}</PMID>"
            f"<Article><Journal><Title>Journal of Medicine</Title>"
            f"<JournalIssue><PubDate><Year>2025</Year></PubDate></JournalIssue></Journal>"
            f"<ArticleTitle>{common_term} study {idx} {extra}</ArticleTitle>"
            f"<Abstract><AbstractText>Clinical evidence for {common_term} "
            f"cohort {idx} with {extra}.</AbstractText></Abstract>"
            f"<Language>eng</Language>"
            f"<PublicationTypeList><PublicationType>Review</PublicationType></PublicationTypeList>"
            f"</Article></MedlineCitation></PubmedArticle>"
        )
    parts.append("</PubmedArticleSet>")
    path.write_text("".join(parts), encoding="utf-8")
    return path


class TestComprehensiveAuditFixes(unittest.TestCase):
    def test_comparator_rejects_duplicate_and_conflicting_judgments(self) -> None:
        import compare_segment_vs_reference as harness

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            conflicting = root / "conflict.csv"
            conflicting.write_text(
                "query_id,pmid,initial_label,adjudication_label\n"
                "q1,10,R,\n"
                "q1,10,N,\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "conflicting duplicate judgment"):
                harness.load_judgments_csv(conflicting)

            exact_dup = root / "dup.csv"
            exact_dup.write_text(
                "query_id,pmid,initial_label,adjudication_label\n"
                "q1,10,R,\n"
                "q1,10,R,\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "duplicate judgment"):
                harness.load_judgments_csv(exact_dup)

            empty_id = root / "empty.csv"
            empty_id.write_text(
                "query_id,pmid,initial_label,adjudication_label\n"
                "q1,,R,\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "empty query_id or pmid"):
                harness.load_judgments_csv(empty_id)

    def test_comparator_separates_candidate_order_and_score_parity(self) -> None:
        import compare_segment_vs_reference as harness

        cm, om, es, tm, _diff = harness._compare_full_pair(
            [["1", -2.0], ["2", -1.0]], [["2", -1.0], ["1", -2.0]]
        )
        self.assertTrue(cm)
        self.assertFalse(om)
        self.assertFalse(es)
        self.assertFalse(tm)

        cm2, om2, es2, tm2, diff2 = harness._compare_full_pair(
            [["1", -2.0], ["2", -1.0]], [["1", -2.0 - 5e-10], ["2", -1.0]]
        )
        self.assertTrue(cm2 and om2 and tm2)
        self.assertFalse(es2)
        self.assertLessEqual(diff2, 1e-9)

        cm3, om3, es3, tm3, _ = harness._compare_full_pair(
            [["1", -2.0]], [["1", -2.5]]
        )
        self.assertTrue(cm3 and om3)
        self.assertFalse(es3)
        self.assertFalse(tm3)

    def test_comparator_unbounded_parity_over_1000_results(self) -> None:
        import compare_segment_vs_reference as harness

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            xml = _build_pubmed_xml(root / "corpus.xml", 1500, common_term="cardiology")
            db = root / "corpus.sqlite"
            seg_dir = root / "seg"
            ingest_file(xml, db)
            build_segment_index(db, seg_dir)

            queries = [("q1", "cardiology"), ("q2", "cardiology rareterm")]
            judgments = {
                "q1": {"3": "R", "6": "N"},
                "q2": {"17": "R", "34": "N"},
            }
            ref = harness.run_reference(str(db), queries, ["and", "or"], limit=25)
            seg = harness.run_segment(str(seg_dir), queries, ["and", "or"], limit=25)
            report = harness._parity_report(ref, seg, queries, judgments, ["and", "or"], limit=25)

            self.assertFalse(report["truncation_limit_applied"])
            or_mode = report["modes"]["or"]
            self.assertGreater(or_mode["full_candidate_count_reference"], 1500)
            self.assertEqual(
                or_mode["full_candidate_count_reference"],
                or_mode["full_candidate_count_segment"],
            )
            self.assertEqual(or_mode["full_candidate_set_match"], 1.0)
            self.assertEqual(or_mode["full_rank_order_match"], 1.0)
            self.assertEqual(or_mode["full_score_within_tolerance_match"], 1.0)
            self.assertIn("macro_recall_at_10", or_mode["reference_metrics"])
            self.assertIn("micro_recall_at_10", or_mode["reference_metrics"])

            with SegmentIndex(seg_dir, verify_hashes=True) as index:
                scored, stats = index.evaluate_all("cardiology", match_mode="or")
                self.assertEqual(len(scored), 1500)
                self.assertEqual(stats.candidate_docs, 1500)

    def test_evaluation_distinguishes_macro_and_micro_recall_and_checks_cutoffs(self) -> None:
        judgments = {
            "q1": {"1": "R"},
            "q2": {str(i): "R" for i in range(10, 19)},
        }
        rankings = {
            "q1": ["1"],
            "q2": ["999"],
        }
        ev = evaluate_run(rankings, judgments, mrr_cutoff=10, recall_cutoff=10, ndcg_cutoff=10)
        self.assertAlmostEqual(ev["macro_recall"], 0.5, places=12)
        self.assertAlmostEqual(ev["pooled_recall"], 0.5, places=12)
        self.assertAlmostEqual(ev["micro_recall"], 0.1, places=12)
        self.assertEqual(ev["total_retrieved_relevant"], 1)
        self.assertEqual(ev["total_relevant_in_pool"], 10)

        ev_other_cutoff = evaluate_run(
            rankings, judgments, mrr_cutoff=5, recall_cutoff=10, ndcg_cutoff=10
        )
        with self.assertRaisesRegex(ValueError, "cutoff mismatch"):
            compare_runs(ev, ev_other_cutoff, metric="mrr")

    def test_judgment_policy_uses_dynamic_cutoff_keys(self) -> None:
        qrels = {"q1": {"1": "R", "2": "N"}}
        rankings = {"q1": ["1", "2"]}
        res5 = evaluate_policy(rankings, qrels, "strict", cutoff=5)
        self.assertIn("ndcg@5", res5)
        self.assertIn("p@5", res5)
        self.assertNotIn("ndcg@10", res5)
        self.assertNotIn("p@10", res5)

    def test_eval_harness_blocks_entity_expansion_topics_xml(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            xml = Path(tmp) / "topics.xml"
            xml.write_text(
                '<?xml version="1.0"?>'
                '<!DOCTYPE topics [<!ENTITY lol "boom">]>'
                '<topics><topic number="1"><summary>&lol;</summary></topic></topics>',
                encoding="utf-8",
            )
            with self.assertRaises(ValueError):
                load_cds_topics(xml)

    def test_retrieval_escapes_like_wildcards_and_rejects_bool_filters(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            xml = _build_pubmed_xml(Path(tmp) / "meta.xml", 1, common_term="sepsis")
            db = Path(tmp) / "meta.sqlite"
            ingest_file(xml, db)

            self.assertEqual(search(db, "sepsis", journal="%"), [])
            self.assertEqual(search(db, "sepsis", journal="Of_Medicine"), [])
            self.assertEqual(len(search(db, "sepsis", journal="of medicine")), 1)
            with self.assertRaisesRegex(ValueError, "booleans"):
                search(db, "sepsis", year_from=True)  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                search(db, "sepsis", limit=True)  # type: ignore[arg-type]

    def test_api_server_handles_non_ascii_bearer_token_as_401(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            xml = _build_pubmed_xml(Path(tmp) / "api.xml", 3)
            db = Path(tmp) / "api.sqlite"
            ingest_file(xml, db)
            server = create_server(db, host="127.0.0.1", port=0, auth_token="secret-token")
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                req = urllib.request.Request(
                    f"http://127.0.0.1:{port}/v1/status",
                    headers={"Authorization": "Bearer caf\u00e9"},
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx:
                    urllib.request.urlopen(req, timeout=5)
                self.assertEqual(ctx.exception.code, 401)
                payload = json.loads(ctx.exception.read().decode("utf-8"))
                self.assertIn("error", payload)
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()

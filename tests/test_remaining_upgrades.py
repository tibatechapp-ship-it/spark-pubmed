"""Regression tests for remaining engineering upgrades (D-07, D-08, D-10, D-15)."""
from __future__ import annotations

import gzip
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from spark.evaluation import compare_runs
from spark.hybrid import hybrid_search
from spark.ingest import ingest_file
from spark.mesh import expand_mesh_query, ingest_mesh
from spark.rerank import rerank
from spark.segment_index import build_segment_index
from spark.semantic import encode_texts


class RemainingUpgradesTests(unittest.TestCase):
    def _build_mesh(self, tmp: Path) -> Path:
        mesh_xml = tmp / "mesh.xml"
        mesh_db = tmp / "mesh.db"
        mesh_xml.write_text(
            '<?xml version="1.0"?><DescriptorRecordSet>'
            "<DescriptorRecord><DescriptorUI>D006333</DescriptorUI>"
            "<DescriptorName><String>Heart Failure</String></DescriptorName>"
            "<TreeNumberList><TreeNumber>C14.280.434</TreeNumber></TreeNumberList>"
            "<ConceptList><Concept><TermList>"
            "<Term><String>Cardiac Failure</String></Term>"
            "</TermList></Concept></ConceptList></DescriptorRecord>"
            "<DescriptorRecord><DescriptorUI>D099999</DescriptorUI>"
            "<DescriptorName><String>Systolic Heart Failure</String></DescriptorName>"
            "<TreeNumberList><TreeNumber>C14.280.434.500</TreeNumber></TreeNumberList>"
            "<ConceptList><Concept><TermList>"
            "<Term><String>HFrEF</String></Term>"
            "</TermList></Concept></ConceptList></DescriptorRecord>"
            "</DescriptorRecordSet>",
            encoding="utf-8",
        )
        ingest_mesh(mesh_xml, mesh_db, dictionary_version="2026.1")
        return mesh_db

    def _build_db(self, tmp: Path) -> Path:
        xml_gz = tmp / "sample.xml.gz"
        db = tmp / "spark.db"
        with gzip.open(xml_gz, "wb") as handle:
            handle.write(
                b'<?xml version="1.0"?><PubmedArticleSet>'
                b"<PubmedArticle><MedlineCitation><PMID>300001</PMID><Article>"
                b"<ArticleTitle>Heart failure mortality study</ArticleTitle>"
                b"<Abstract><AbstractText>SGLT2 inhibitors reduce hospitalization."
                b"</AbstractText></Abstract></Article></MedlineCitation></PubmedArticle>"
                b"<PubmedArticle><MedlineCitation><PMID>300002</PMID><Article>"
                b"<ArticleTitle>Sepsis early antibiotics</ArticleTitle>"
                b"<Abstract><AbstractText>Lactate clearance improves survival."
                b"</AbstractText></Abstract></Article></MedlineCitation></PubmedArticle>"
                b"</PubmedArticleSet>"
            )
        ingest_file(xml_gz, db)
        return db

    def test_mesh_phrase_and_descendant_expansion(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            mesh_db = self._build_mesh(tmp)
            default_multi = expand_mesh_query(mesh_db, "heart failure mortality")
            self.assertNotIn("Cardiac Failure", default_multi)
            phrase = expand_mesh_query(
                mesh_db, "heart failure mortality", match_phrases=True
            )
            self.assertIn("Cardiac Failure", phrase)
            self.assertIn('"mortality"', phrase)
            desc = expand_mesh_query(
                mesh_db, "Heart Failure", include_descendants=True
            )
            self.assertIn("Systolic Heart Failure", desc)
            self.assertIn("HFrEF", desc)
            # Ingest same MeSH rows into article DB and verify hybrid retrieval via synonym
            db = self._build_db(tmp)
            mesh_xml = tmp / "mesh.xml"
            ingest_mesh(mesh_xml, db, dictionary_version="2026.1")
            hit = hybrid_search(
                db, "cardiac failure mortality", limit=2, mesh_phrases=True
            )
            self.assertEqual(hit["channels_used"], ["lexical_fts5_mesh"])
            self.assertEqual([r["pmid"] for r in hit["results"]], ["300001"])

    def test_hybrid_search_rrf_rerank_segment_and_cli(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            db = self._build_db(tmp)
            seg_dir = tmp / "seg"
            build_segment_index(db, seg_dir)

            res = hybrid_search(
                db,
                "heart failure",
                limit=2,
                candidate_pool=5,
                segment_index=seg_dir,
                vector_searcher=lambda _q, _k: [("300002", 0.99), ("300001", 0.80)],
                reranker_fn=lambda _q, passages, top_k: [
                    {"index": 1, "text": passages[1], "score": 0.95},
                    {"index": 0, "text": passages[0], "score": 0.10},
                ][:top_k],
            )
            self.assertEqual(
                res["channels_used"], ["lexical_segment", "dense_vector"]
            )
            self.assertTrue(res["reranked"])
            self.assertEqual(len(res["results"]), 2)
            self.assertIn("rerank_score", res["results"][0])
            self.assertIn("channel_ranks", res["results"][0])

            with self.assertRaises(ValueError):
                hybrid_search(db, "heart", vector_index=tmp / "idx")

            env = os.environ.copy()
            env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
            proc = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "spark.cli",
                    "hybrid-search",
                    "heart failure",
                    "--db",
                    str(db),
                    "--limit",
                    "2",
                ],
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr)
            payload = json.loads(proc.stdout)
            self.assertEqual(payload["channels_used"], ["lexical_fts5"])
            self.assertEqual(payload["results"][0]["pmid"], "300001")

    def test_compare_runs_centered_and_verify_means(self) -> None:
        base = {
            "mrr": 0.2,
            "per_query": {f"q{i}": {"mrr": 0.2} for i in range(12)},
        }
        cand = {
            "mrr": 0.8,
            "per_query": {f"q{i}": {"mrr": 0.8} for i in range(12)},
        }
        res = compare_runs(base, cand, metric="mrr", centered=True, verify_means=True)
        self.assertEqual(res["p_value_method"], "centered_paired_bootstrap")
        self.assertTrue(res["significant"])
        self.assertLess(res["p_value"], 0.05)

        bad_base = {
            "mrr": 0.99,
            "per_query": {f"q{i}": {"mrr": 0.2} for i in range(12)},
        }
        with self.assertRaises(ValueError):
            compare_runs(bad_base, cand, metric="mrr", verify_means=True)

    def test_ml_adapters_reject_file_paths(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            not_a_dir = Path(td) / "model.bin"
            not_a_dir.write_text("x", encoding="utf-8")
            with self.assertRaises(NotADirectoryError):
                encode_texts(not_a_dir, ["hello"])
            with self.assertRaises(NotADirectoryError):
                rerank(not_a_dir, "query", ["passage"])


if __name__ == "__main__":
    unittest.main()

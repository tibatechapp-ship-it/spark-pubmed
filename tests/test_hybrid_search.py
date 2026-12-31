"""Tests for the unified hybrid retrieval path (priority-1 wiring)."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from importlib.util import find_spec
from pathlib import Path
from typing import Any

from spark.hybrid import (
    MAX_CANDIDATE_DEPTH,
    hybrid_search,
    lexical_corpus_identity,
    load_vector_channel,
)
from spark.retrieval import explain_fusion, search

ARTICLES = [
    (8801, "Cardiac rehabilitation outcomes",
     "Exercise therapy improves outcomes after cardiac events."),
    (8802, "Beta-blocker therapy after myocardial infarction",
     "Randomized trial of beta-blocker therapy in cardiac patients."),
    (8803, "Pediatric asthma management",
     "Inhaled corticosteroids for childhood asthma control."),
    (8804, "Diabetes glucose monitoring", None),
]


def _pubmed_bytes() -> bytes:
    parts = []
    for pmid, title, abstract in ARTICLES:
        abstract_xml = (
            f"<Abstract><AbstractText>{abstract}</AbstractText></Abstract>"
            if abstract
            else ""
        )
        parts.append(
            (
                f"<PubmedArticle><MedlineCitation><PMID>{pmid}</PMID><Article>"
                f"<ArticleTitle>{title}</ArticleTitle>{abstract_xml}"
                f"</Article></MedlineCitation></PubmedArticle>"
            ).encode()
        )
    return b'<?xml version="1.0"?><PubmedArticleSet>' + b"".join(parts) + b"</PubmedArticleSet>"


class _FakeVectorChannel:
    """Deterministic in-memory channel satisfying the hybrid contract."""

    def __init__(self, ranking, size=None):
        self._ranking = [(str(pmid), float(score)) for pmid, score in ranking]
        self._size = len(self._ranking) if size is None else size
        self.searches: list[tuple[object, int]] = []

    def __len__(self) -> int:
        return self._size

    def search(self, query_vector, *, limit):
        self.searches.append((query_vector, limit))
        return self._ranking[:limit]


def _fake_embed(_text):
    return [0.5, 0.5]


def _reversing_reranker(_query, passages, *, top_k):
    return [
        {"index": index, "score": float(len(passages) - index)}
        for index in reversed(range(min(top_k, len(passages))))
    ]


class TestHybridSearch(unittest.TestCase):
    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        root = Path(self._temporary.name)
        self.database = root / "spark.db"
        (root / "pubmed.xml").write_bytes(_pubmed_bytes())
        from spark.ingest import ingest_file

        ingest_file(root / "pubmed.xml", self.database)

    def tearDown(self) -> None:
        self._temporary.cleanup()

    def test_lexical_only_unified_shape(self) -> None:
        plain = search(self.database, "cardiac", 10)
        result = hybrid_search(self.database, "cardiac", 10)
        self.assertEqual(list(result["channels"]), ["lexical_fts5"])
        self.assertEqual(
            [row["pmid"] for row in result["results"]],
            [row["pmid"] for row in plain],
        )
        self.assertEqual(result["match_mode"], "or")
        self.assertFalse(result["rerank_applied"])
        self.assertEqual(result["unresolved_vector_hits"], 0)
        for row in result["results"]:
            self.assertIn("fused_score", row)
            self.assertIn("fusion_trace", row)

    def test_hybrid_fusion_matches_explain_fusion_ordering(self) -> None:
        channel = _FakeVectorChannel([(8803, 0.99), (8802, 0.90), (8801, 0.80)])
        result = hybrid_search(
            self.database,
            "cardiac",
            10,
            vector_channel=channel,
            embed_query=_fake_embed,
        )
        expected = explain_fusion(
            {
                "lexical_fts5": [
                    row["pmid"] for row in search(self.database, "cardiac", 10)
                ],
                "dense_vector": ["8803", "8802", "8801"],
            },
            k=60,
        )
        self.assertEqual(
            [row["pmid"] for row in result["results"]],
            [item["pmid"] for item in expected],
        )
        self.assertEqual(list(result["channels"]), ["lexical_fts5", "dense_vector"])
        self.assertEqual(len(channel.searches), 1)
        for row in result["results"]:
            if "dense_vector" in row["fusion_trace"]:
                self.assertIn("contribution", row["fusion_trace"]["dense_vector"])

    def test_weights_control_channel_dominance(self) -> None:
        channel = _FakeVectorChannel([(8803, 0.99), (8802, 0.90)])
        lexical_only = hybrid_search(
            self.database, "cardiac", 10,
            vector_channel=channel, embed_query=_fake_embed,
            fusion_weights={"lexical_fts5": 10.0, "dense_vector": 0.0},
        )
        self.assertEqual(
            [row["pmid"] for row in lexical_only["results"]],
            [row["pmid"] for row in search(self.database, "cardiac", 10)],
        )
        vector_only = hybrid_search(
            self.database, "cardiac", 10,
            vector_channel=channel, embed_query=_fake_embed,
            fusion_weights={"lexical_fts5": 0.0, "dense_vector": 10.0},
        )
        self.assertEqual(
            [row["pmid"] for row in vector_only["results"]], ["8803", "8802"]
        )

    def test_invalid_fusion_inputs_fail_closed(self) -> None:
        channel = _FakeVectorChannel([(8801, 0.9)])
        with self.assertRaisesRegex(ValueError, "name every channel"):
            hybrid_search(
                self.database, "cardiac", 10,
                vector_channel=channel, embed_query=_fake_embed,
                fusion_weights={"lexical_fts5": 1.0},
            )
        with self.assertRaisesRegex(ValueError, "non-negative"):
            hybrid_search(
                self.database, "cardiac", 10,
                vector_channel=channel, embed_query=_fake_embed,
                fusion_weights={"lexical_fts5": -1.0, "dense_vector": 1.0},
            )
        with self.assertRaisesRegex(ValueError, "finite"):
            hybrid_search(
                self.database, "cardiac", 10,
                vector_channel=channel, embed_query=_fake_embed,
                fusion_weights={"lexical_fts5": 1.0, "dense_vector": float("nan")},
            )
        with self.assertRaisesRegex(ValueError, "fusion_k"):
            hybrid_search(
                self.database, "cardiac", 10,
                vector_channel=channel, embed_query=_fake_embed, fusion_k=0,
            )

    def test_channel_and_embedding_are_paired(self) -> None:
        with self.assertRaisesRegex(ValueError, "both vector_channel and embed_query"):
            hybrid_search(self.database, "cardiac", 10, embed_query=_fake_embed)
        with self.assertRaisesRegex(ValueError, "both vector_channel and embed_query"):
            hybrid_search(
                self.database, "cardiac", 10, vector_channel=_FakeVectorChannel([])
            )

    def test_limit_and_depth_bounds(self) -> None:
        with self.assertRaises(ValueError):
            hybrid_search(self.database, "cardiac", 0)
        with self.assertRaises(ValueError):
            hybrid_search(self.database, "cardiac", 10_000)
        with self.assertRaisesRegex(ValueError, "at least limit"):
            hybrid_search(self.database, "cardiac", 50, candidate_depth=10)
        with self.assertRaisesRegex(ValueError, "not exceed"):
            hybrid_search(
                self.database, "cardiac", 10,
                candidate_depth=MAX_CANDIDATE_DEPTH + 1,
            )
        bounded = hybrid_search(self.database, "cardiac", 3, candidate_depth=3)
        self.assertLessEqual(len(bounded["results"]), 3)
        self.assertEqual(bounded["candidate_depth"], 3)

    def test_unresolved_vector_hits_dropped_and_counted(self) -> None:
        channel = _FakeVectorChannel([(9999999, 0.99)])
        result = hybrid_search(
            self.database, "zzzqqq", 10,
            vector_channel=channel, embed_query=_fake_embed,
        )
        self.assertEqual(result["results"], [])
        self.assertEqual(result["unresolved_vector_hits"], 1)
        self.assertEqual(result["channels"]["dense_vector"], ["9999999"])

    def test_empty_vector_channel_still_reports_channel(self) -> None:
        channel = _FakeVectorChannel([])
        result = hybrid_search(
            self.database, "cardiac", 10,
            vector_channel=channel, embed_query=_fake_embed,
        )
        self.assertEqual(result["channels"]["dense_vector"], [])
        self.assertEqual(
            [row["pmid"] for row in result["results"]],
            [row["pmid"] for row in search(self.database, "cardiac", 10)],
        )

    def test_reranker_reorders_window_and_marks_rows(self) -> None:
        base = hybrid_search(self.database, "therapy", 10)
        base_order = [row["pmid"] for row in base["results"]]
        self.assertGreaterEqual(len(base_order), 2)
        reranked = hybrid_search(
            self.database, "therapy", 10,
            reranker=_reversing_reranker,
        )
        self.assertTrue(reranked["rerank_applied"])
        self.assertEqual(
            [row["pmid"] for row in reranked["results"]],
            list(reversed(base_order)),
        )
        for row in reranked["results"]:
            self.assertIn("rerank_score", row)
            self.assertIn("fused_score", row)

    def test_rerank_top_k_bounds(self) -> None:
        with self.assertRaisesRegex(ValueError, "rerank_top_k"):
            hybrid_search(self.database, "therapy", 10, rerank_top_k=0)
        with self.assertRaisesRegex(ValueError, "rerank_top_k"):
            hybrid_search(self.database, "therapy", 10, rerank_top_k=11)

    def test_match_mode_passthrough(self) -> None:
        strict = hybrid_search(self.database, "therapy cardiac", 10, match_mode="and")
        plain = search(self.database, "therapy cardiac", 10, match_mode="and")
        self.assertEqual(strict["match_mode"], "and")
        self.assertEqual(
            [row["pmid"] for row in strict["results"]],
            [row["pmid"] for row in plain],
        )

    def test_reranker_skips_empty_passages(self) -> None:
        channel = _FakeVectorChannel([(8804, 0.99), (8801, 0.90)])
        result = hybrid_search(
            self.database, "zzzqqq", 10,
            vector_channel=channel, embed_query=_fake_embed,
            reranker=_reversing_reranker,
        )
        # 8804 has a title but no abstract: still rerankable text, while the
        # reversed reranker must place the window first deterministically.
        self.assertTrue(result["rerank_applied"])
        self.assertEqual(
            [row["pmid"] for row in result["results"]], ["8801", "8804"]
        )


class TestHybridCli(unittest.TestCase):
    """The CLI hybrid flags fail closed with the documented JSON error."""

    def setUp(self) -> None:
        self.src_path = str(Path(__file__).resolve().parent.parent / "src")
        self._temporary = tempfile.TemporaryDirectory()
        root = Path(self._temporary.name)
        (root / "pubmed.xml").write_bytes(_pubmed_bytes())
        from spark.ingest import ingest_file

        self.database = root / "spark.db"
        ingest_file(root / "pubmed.xml", self.database)

    def tearDown(self) -> None:
        self._temporary.cleanup()

    def _run_cli(self, *arguments: str) -> Any:
        env = os.environ.copy()
        existing = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = (
            f"{self.src_path}{os.pathsep}{existing}" if existing else self.src_path
        )
        return subprocess.run(
            [sys.executable, "-m", "spark.cli", *arguments],
            check=False,
            capture_output=True,
            text=True,
            env=env,
        )

    def test_vector_model_is_required_with_vector_index(self) -> None:
        result = self._run_cli(
            "search", "cardiac",
            "--db", str(self.database),
            "--vector-index", "vectors.faiss",
        )
        self.assertEqual(result.returncode, 1)
        payload = json.loads(result.stderr)
        self.assertIn("--vector-model is required", payload["error"])

    def test_hybrid_fails_closed_without_vector_extras(self) -> None:
        if find_spec("faiss") is not None:
            self.skipTest("faiss installed; the missing-extras path is unreachable")
        result = self._run_cli(
            "search", "cardiac",
            "--db", str(self.database),
            "--vector-index", "vectors.faiss",
            "--vector-model", "models/encoder",
        )
        self.assertEqual(result.returncode, 1)
        payload = json.loads(result.stderr)
        self.assertIn("vector dependencies", payload["error"])


class TestCorpusIdentity(unittest.TestCase):
    def _ingest(self, root: Path, pmid: int, title: str) -> Path:
        from spark.ingest import ingest_file

        database = root / f"spark-{pmid}.db"
        article = (
            f"<PubmedArticle><MedlineCitation><PMID>{pmid}</PMID><Article>"
            f"<ArticleTitle>{title}</ArticleTitle>"
            "</Article></MedlineCitation></PubmedArticle>"
        ).encode()
        (root / f"pubmed-{pmid}.xml").write_bytes(
            b'<?xml version="1.0"?><PubmedArticleSet>'
            + article
            + b"</PubmedArticleSet>"
        )
        ingest_file(root / f"pubmed-{pmid}.xml", database)
        return database

    def test_identity_is_deterministic_and_content_sensitive(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = self._ingest(root, 7001, "Title one")
            again = lexical_corpus_identity(first)
            self.assertEqual(lexical_corpus_identity(first), again)
            other = self._ingest(root, 7002, "Title two")
            self.assertNotEqual(lexical_corpus_identity(first), lexical_corpus_identity(other))

    def test_missing_database_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(ValueError, "missing or uninitialized"):
                lexical_corpus_identity(Path(directory) / "absent.db")

    def test_load_vector_channel_fails_without_vector_extras(self) -> None:
        if find_spec("faiss") is not None:
            self.skipTest("faiss installed; the missing-extras path is unreachable")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = self._ingest(root, 7003, "Identity binding")
            with self.assertRaises(RuntimeError):
                load_vector_channel(root / "vectors.faiss", database)

    def test_load_vector_channel_fails_closed_on_missing_manifest(self) -> None:
        if find_spec("faiss") is None:
            self.skipTest("core suite without faiss asserts the RuntimeError above")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            database = self._ingest(root, 7004, "Manifest binding")
            with self.assertRaisesRegex(ValueError, "manifest is missing"):
                load_vector_channel(root / "vectors.faiss", database)


class TestSegmentBinding(unittest.TestCase):
    """P0-1 (2026-12-30 review): the segment channel is corpus-bound, fail closed.

    ``hybrid_search`` computes the database corpus identity and pins the
    segment index to it before ranking; an index built over different corpus
    bytes — or a manifest that predates the binding field — is refused.
    """

    def setUp(self) -> None:
        self._temporary = tempfile.TemporaryDirectory()
        root = Path(self._temporary.name)
        self.root = root
        self.database = root / "spark.db"
        (root / "pubmed.xml").write_bytes(_pubmed_bytes())
        from spark.ingest import ingest_file
        from spark.segment_index import build_segment_index

        ingest_file(root / "pubmed.xml", self.database)
        self.index_dir = root / "segment-index"
        build_segment_index(self.database, self.index_dir)

    def tearDown(self) -> None:
        self._temporary.cleanup()

    def test_segment_channel_runs_with_verified_binding(self) -> None:
        result = hybrid_search(self.database, "cardiac", 10, segment_index=self.index_dir)
        self.assertEqual(list(result["channels"]), ["lexical_segment"])
        self.assertIsNotNone(result["corpus_binding"])
        self.assertTrue(result["corpus_binding"].strip())

    def test_lexical_only_result_has_no_binding(self) -> None:
        result = hybrid_search(self.database, "cardiac", 10)
        self.assertIsNone(result["corpus_binding"])

    def test_updated_database_fails_closed(self) -> None:
        extra = (
            b'<?xml version="1.0"?><PubmedArticleSet>'
            b"<PubmedArticle><MedlineCitation><PMID>8805</PMID><Article>"
            b"<ArticleTitle>Unrelated new oncology report</ArticleTitle>"
            b"</Article></MedlineCitation></PubmedArticle>"
            b"</PubmedArticleSet>"
        )
        (self.root / "pubmed-extra.xml").write_bytes(extra)
        from spark.ingest import ingest_file

        ingest_file(self.root / "pubmed-extra.xml", self.database)
        with self.assertRaisesRegex(ValueError, "built over corpus"):
            hybrid_search(
                self.database, "cardiac", 10, segment_index=self.index_dir
            )

    def test_premature_manifest_fails_closed(self) -> None:
        import json

        manifest_path = self.index_dir / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["source"].pop("corpus_sha256")
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "corpus_sha256 missing"):
            hybrid_search(
                self.database, "cardiac", 10, segment_index=self.index_dir
            )


if __name__ == "__main__":
    unittest.main()

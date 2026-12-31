"""Standalone tests for the grouped mmap segment index (stdlib + unittest).

Covers build integrity, promotion rollback, NPY/semantic corruption rejection,
manifest compatibility, query semantics and bit-exact parity with the reference
FTS5 engine.  No network access; corpora are synthetic and tiny.
"""
from __future__ import annotations

import array
import json
import os
import random
import sqlite3
import struct
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import spark.segment_index as si  # noqa: E402
from spark.ingest import initialize_database  # noqa: E402
from spark.retrieval import search as ref_search  # noqa: E402

WORDS = ["cancer", "therapy", "pd", "1", "tnf", "α", "cafe", "naive", "x", "y",
         "beta", "cell", "trial", "risk", "mortality", "sepsis", "shock", "gene"]


def make_db(path, rows):
    con = sqlite3.connect(path)
    initialize_database(con)
    for pmid, title, abstract, mesh in rows:
        con.execute("INSERT INTO docs(pmid,title,abstract,doi,pmcid,mesh_json,content_sha256) "
                    "VALUES(?,?,?,?,?,?,?)", (pmid, title, abstract, "", "", mesh, "0" * 64))
        con.execute("INSERT INTO docs_fts(rowid,pmid,title,abstract,mesh) VALUES(?,?,?,?,?)",
                    (int(pmid), pmid, title, abstract, mesh))
    con.commit()
    con.close()


def simple_rows():
    return [
        ("100", "cancer therapy trial", "cancer mortality risk", '["Neoplasms"]'),
        ("99", "cancer therapy trial", "cancer mortality risk", '["Neoplasms"]'),
        ("20", "PD-1 inhibitors", "pd-1 blockade in cancer", '[]'),
        ("7", "Αλφα βήτα", "TNF-α and NF-κB signalling", '[]'),
        ("5", "café naïve", "résumé café", '[]'),
        ("3", "", "", '[]'),
        ("11", "therapy", "cancer", '[]'),
        ("200", "sepsis shock", "sepsis shock mortality", '["Sepsis"]'),
    ]


def random_rows(seed=7, n=60):
    rng = random.Random(seed)
    pmids = rng.sample(range(1, 100000), n)
    rows = []
    for i, p in enumerate(pmids):
        def text(k):
            parts = []
            for _ in range(k):
                w = rng.choice(WORDS)
                r = rng.random()
                if r < 0.15:
                    w = w.upper()
                elif r < 0.25:
                    w = w + "-" + rng.choice(WORDS)
                parts.append(w)
            return " ".join(parts)
        if i % 11 == 0:
            rows.append((str(p), "", "", "[]"))
        else:
            rows.append((str(p), text(rng.randint(0, 6)), text(rng.randint(0, 14)),
                         json.dumps(rng.sample(["Neoplasms", "Sepsis"], rng.randint(0, 2)))))
    return rows


class TempCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.db = self.root / "corpus.sqlite"
        self.idx = self.root / "index"

    def tearDown(self):
        self._tmp.cleanup()

    def build(self, rows=None, **kw):
        make_db(self.db, simple_rows() if rows is None else rows)
        return si.build_segment_index(self.db, self.idx, **kw)


def rewrite_npy(index_dir, rel, values, dtype):
    si.write_npy(Path(index_dir) / rel, values, dtype)


def read_array(index_dir, rel, dtype):
    _, code, _ = si._DTYPES[dtype]
    descr, n, off = si.read_npy_header(Path(index_dir) / rel)
    with open(Path(index_dir) / rel, "rb") as handle:
        handle.seek(off)
        raw = handle.read()
    return array.array(code, raw)


def tamper_manifest(index_dir, mutate):
    path = Path(index_dir) / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    mutate(manifest)
    path.write_text(json.dumps(manifest), encoding="utf-8")


class TestNpyCodec(unittest.TestCase):
    def test_roundtrip_all_dtypes(self):
        with tempfile.TemporaryDirectory() as tmp:
            for dtype, code, vals in [("u8", "Q", [7, 99, 100]), ("u4", "I", [1, 2, 3]),
                                      ("u2", "H", [1, 65535]), ("u1", "B", [0, 255])]:
                p = Path(tmp) / f"{dtype}.npy"
                si.write_npy(p, array.array(code, vals), dtype)
                view = si.open_npy(p, dtype, len(vals))
                self.assertEqual(list(view), vals)
                view.release()

    def test_numpy_crosscheck(self):
        try:
            import numpy as np
        except ImportError:
            self.skipTest("numpy not installed")
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "a.npy"
            si.write_npy(p, array.array("I", [5, 6, 7]), "u4")
            loaded = np.load(p, allow_pickle=False)
            self.assertEqual(loaded.dtype, np.uint32)
            self.assertEqual(loaded.tolist(), [5, 6, 7])

    def test_reject_bad_headers(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "bad.npy"
            data = struct.pack("<III", 1, 2, 3)
            good_header = "{'descr': '<u4', 'fortran_order': False, 'shape': (3,), }"
            good_header += " " * ((64 - (10 + len(good_header) + 1) % 64) % 64) + "\n"
            preamble = b"\x93NUMPY\x01\x00" + struct.pack("<H", len(good_header))
            variants = {
                "magic": b"\x93NUMPX\x01\x00" + struct.pack("<H", len(good_header))
                         + good_header.encode() + data,
                "fortran": preamble + good_header.replace("False", "True ").encode() + data,
                "trailing": preamble + good_header.encode() + data + b"XX",
            }
            for name, blob in variants.items():
                p.write_bytes(blob)
                with self.assertRaises(si.SegmentIndexError, msg=name):
                    si.open_npy(p, "u4", 3)


class TestBuild(TempCase):
    def test_build_correct_and_validate(self):
        manifest = self.build(segment_size=3)
        stats = manifest["stats"]
        self.assertEqual(stats["n_docs"], 8)
        self.assertEqual(stats["n_segments"], 3)
        self.assertEqual(stats["n_positions"], stats["total_tokens"])
        self.assertTrue((self.idx / "manifest.json").is_file())
        self.assertEqual(si.validate_index(self.idx), stats)

    def test_empty_corpus_rejected(self):
        make_db(self.db, [])
        with self.assertRaisesRegex(si.BuildError, "empty"):
            si.build_segment_index(self.db, self.idx)

    def test_segment_size_invalid(self):
        make_db(self.db, simple_rows())
        for bad in (0, -1, True, "x"):
            with self.assertRaises(si.BuildError):
                si.build_segment_index(self.db, self.idx, segment_size=bad)

    def test_docs_fts_count_mismatch(self):
        make_db(self.db, simple_rows())
        con = sqlite3.connect(self.db)
        con.execute("DELETE FROM docs WHERE pmid='3'")
        con.commit()
        con.close()
        with self.assertRaisesRegex(si.BuildError, "row counts differ"):
            si.build_segment_index(self.db, self.idx)

    def test_docs_fts_pmid_set_mismatch(self):
        make_db(self.db, simple_rows())
        con = sqlite3.connect(self.db)
        con.execute("UPDATE docs SET pmid='999' WHERE pmid='3'")
        con.commit()
        con.close()
        with self.assertRaisesRegex(si.BuildError, "PMID sets differ"):
            si.build_segment_index(self.db, self.idx)

    def test_path_overlap_rejected(self):
        make_db(self.db, simple_rows())
        with self.assertRaisesRegex(si.BuildError, "overlaps"):
            si.build_segment_index(self.db, self.root)
        with self.assertRaises(si.BuildError):
            si.build_segment_index(self.db, self.db)

    def test_refuse_overwrite_foreign_dir(self):
        make_db(self.db, simple_rows())
        self.idx.mkdir()
        (self.idx / " precious.txt").write_text("data")
        with self.assertRaisesRegex(si.BuildError, "refusing to overwrite"):
            si.build_segment_index(self.db, self.idx)
        self.assertTrue((self.idx / " precious.txt").exists())

    def test_build_failure_preserves_previous(self):
        self.build()
        original = (self.idx / "manifest.json").read_text()
        con = sqlite3.connect(self.db)
        con.execute("DELETE FROM docs WHERE pmid='3'")
        con.commit()
        con.close()
        with self.assertRaises(si.BuildError):
            si.build_segment_index(self.db, self.idx)
        self.assertEqual((self.idx / "manifest.json").read_text(), original)
        si.validate_index(self.idx)

    def test_rebuild_replaces_valid_index(self):
        first = self.build()
        second = si.build_segment_index(self.db, self.idx, segment_size=2)
        self.assertEqual(second["stats"]["n_segments"], 4)
        self.assertNotEqual(first["stats"]["n_segments"], second["stats"]["n_segments"])
        si.validate_index(self.idx)


class TestPromotion(TempCase):
    def _patch_replace(self, fail):
        real = os.replace

        def flaky(a, b):
            if fail(str(a), str(b)):
                raise OSError("injected rename failure")
            return real(a, b)
        return mock.patch("spark.segment_index.os.replace", side_effect=flaky)

    def test_rollback_on_promote_failure(self):
        self.build()
        original = (self.idx / "manifest.json").read_text()
        out = str(self.idx)
        with self._patch_replace(lambda a, b: b == out and ".spark-staging-" in a):
            with self.assertRaisesRegex(si.BuildError, "restored"):
                si.build_segment_index(self.db, self.idx, segment_size=2)
        self.assertEqual((self.idx / "manifest.json").read_text(), original)
        si.validate_index(self.idx)
        self.assertFalse(list(self.root.glob(".spark-staging-*")))
        self.assertFalse(list(self.root.glob(".spark-backup-*")))

    def test_rollback_on_backup_failure(self):
        self.build()
        original = (self.idx / "manifest.json").read_text()
        with self._patch_replace(lambda a, b: ".spark-backup-" in b):
            with self.assertRaisesRegex(si.BuildError, "aside"):
                si.build_segment_index(self.db, self.idx, segment_size=2)
        self.assertEqual((self.idx / "manifest.json").read_text(), original)
        si.validate_index(self.idx)
        self.assertFalse(list(self.root.glob(".spark-staging-*")))


class TestLoadCorruption(TempCase):
    def setUp(self):
        super().setUp()
        self.build(segment_size=3)

    def test_hash_mismatch_detected(self):
        path = self.idx / "pmids.npy"
        blob = bytearray(path.read_bytes())
        blob[-1] ^= 0xFF
        path.write_bytes(blob)
        with self.assertRaisesRegex(si.CorruptIndexError, "SHA-256"):
            si.SegmentIndex(self.idx, verify_hashes=True)

    def test_truncate_each_file(self):
        files = [p for p in self.idx.rglob("*.npy")]
        for path in files:
            with self.subTest(file=str(path.relative_to(self.idx))):
                original = path.read_bytes()
                path.write_bytes(original[: max(1, len(original) // 2)])
                with self.assertRaises(si.CorruptIndexError):
                    si.SegmentIndex(self.idx, verify_hashes=True)
                path.write_bytes(original)

    def test_zero_tf_rejected(self):
        tfs = read_array(self.idx, "segments/seg-00000/post_tf.npy", "u2")
        tfs[0] = 0
        rewrite_npy(self.idx, "segments/seg-00000/post_tf.npy", tfs, "u2")
        with self.assertRaisesRegex(si.CorruptIndexError, "zero TF"):
            si.SegmentIndex(self.idx, verify_hashes=False)

    def test_delta_zero_rejected(self):
        deltas = read_array(self.idx, "segments/seg-00000/post_deltas.npy", "u4")
        deltas[0] = 0
        rewrite_npy(self.idx, "segments/seg-00000/post_deltas.npy", deltas, "u4")
        with self.assertRaisesRegex(si.CorruptIndexError, "non-positive posting delta"):
            si.SegmentIndex(self.idx, verify_hashes=False)

    def test_delta_out_of_range_rejected(self):
        deltas = read_array(self.idx, "segments/seg-00000/post_deltas.npy", "u4")
        deltas[0] = 0xFFFFFFFF
        rewrite_npy(self.idx, "segments/seg-00000/post_deltas.npy", deltas, "u4")
        with self.assertRaisesRegex(si.CorruptIndexError, "out of range"):
            si.SegmentIndex(self.idx, verify_hashes=False)

    def test_bad_term_offsets_rejected(self):
        offsets = read_array(self.idx, "segments/seg-00000/term_offsets.npy", "u8")
        offsets[1] = offsets[-1]
        offsets[2] = 1
        rewrite_npy(self.idx, "segments/seg-00000/term_offsets.npy", offsets, "u8")
        with self.assertRaises(si.CorruptIndexError):
            si.SegmentIndex(self.idx, verify_hashes=False)

    def test_duplicate_pmid_rejected(self):
        pmids = read_array(self.idx, "pmids.npy", "u8")
        pmids[1] = pmids[0]
        rewrite_npy(self.idx, "pmids.npy", pmids, "u8")
        with self.assertRaisesRegex(si.CorruptIndexError, "strictly increasing"):
            si.SegmentIndex(self.idx, verify_hashes=False)

    def test_duplicate_vocab_rejected(self):
        db = self.root / "dupvocab.sqlite"
        idx = self.root / "dupvocab_index"
        make_db(db, [("1", "aa bb cc", "dd ee ff", "[]"), ("2", "aa bb", "cc dd", "[]")])
        si.build_segment_index(db, idx, segment_size=1)
        seg_rel = "segments/seg-00000"
        vb = read_array(idx, seg_rel + "/vocab_bytes.npy", "u1")
        vo = read_array(idx, seg_rel + "/vocab_offsets.npy", "u8")
        vb[vo[1]:vo[2]] = vb[vo[0]:vo[1]]
        rewrite_npy(idx, seg_rel + "/vocab_bytes.npy", vb, "u1")
        with self.assertRaisesRegex(si.CorruptIndexError, "sorted/unique"):
            si.SegmentIndex(idx, verify_hashes=False)

    def test_df_mismatch_rejected_deep(self):
        df = read_array(self.idx, "df.npy", "u4")
        df[0] += 1
        rewrite_npy(self.idx, "df.npy", df, "u4")
        with self.assertRaisesRegex(si.CorruptIndexError, "DF disagrees"):
            si.SegmentIndex(self.idx, verify_hashes=False, deep=True)

    def test_position_count_mismatch_rejected(self):
        po = read_array(self.idx, "segments/seg-00000/post_pos_offsets.npy", "u8")
        po[1] = po[1] + 1 if po[1] + 1 <= po[2] else po[1] - 1
        rewrite_npy(self.idx, "segments/seg-00000/post_pos_offsets.npy", po, "u8")
        with self.assertRaises(si.CorruptIndexError):
            si.SegmentIndex(self.idx, verify_hashes=False)


class TestManifestCompat(TempCase):
    def setUp(self):
        super().setUp()
        self.build(segment_size=3)

    def test_wrong_version(self):
        tamper_manifest(self.idx, lambda m: m.update(format_version=999))
        with self.assertRaisesRegex(si.IncompatibleIndexError, "format version"):
            si.SegmentIndex(self.idx)

    def test_wrong_kind(self):
        tamper_manifest(self.idx, lambda m: m.update(kind="other/v9"))
        with self.assertRaisesRegex(si.IncompatibleIndexError, "kind"):
            si.SegmentIndex(self.idx)

    def test_wrong_bm25(self):
        tamper_manifest(self.idx, lambda m: m["bm25"].update(k1=2.0))
        with self.assertRaisesRegex(si.IncompatibleIndexError, "BM25"):
            si.SegmentIndex(self.idx)

    def test_tokenizer_fingerprint_guard(self):
        tamper_manifest(self.idx,
                        lambda m: m["tokenizer"].update(fingerprint_sha256="0" * 64))
        with self.assertRaisesRegex(si.IncompatibleIndexError, "tokenizer differs"):
            si.SegmentIndex(self.idx)

    def test_missing_manifest(self):
        (self.idx / "manifest.json").unlink()
        with self.assertRaises(si.CorruptIndexError):
            si.SegmentIndex(self.idx)

    def test_stats_inconsistent(self):
        tamper_manifest(self.idx, lambda m: m["stats"].update(n_segments=99))
        with self.assertRaises(si.CorruptIndexError):
            si.SegmentIndex(self.idx)


class TestQuery(TempCase):
    def setUp(self):
        super().setUp()
        self.build(segment_size=3)
        self.index = si.SegmentIndex(self.idx)

    def tearDown(self):
        self.index.close()
        super().tearDown()

    def test_no_results(self):
        for mode in ("and", "or", "narrow"):
            self.assertEqual(self.index.search("zzzzabsent", match_mode=mode), [])
        self.assertEqual(self.index.search("cancer zzzzabsent", match_mode="and"), [])

    def test_bm25_ties_pmid_text_order(self):
        rows = self.index.search("cancer", match_mode="or")
        tied = [r for r in rows if r["pmid"] in ("99", "100")]
        self.assertEqual([r["pmid"] for r in tied], ["100", "99"])
        self.assertEqual(tied[0]["score"], tied[1]["score"])
        ref = ref_search(self.db, "cancer", limit=100, match_mode="or")
        self.assertEqual([(r["pmid"], r["score"]) for r in rows],
                         [(r["pmid"], r["score"]) for r in ref])

    def test_empty_phrase_token(self):
        self.assertEqual(self.index.search("cancer -", match_mode="and"), [])
        self.assertEqual(self.index.search("cancer -", match_mode="or"),
                         self.index.search("cancer", match_mode="or"))

    def test_duplicate_query_token(self):
        once = self.index.search("cancer", match_mode="or")
        twice = self.index.search("cancer cancer", match_mode="or")
        self.assertEqual([r["pmid"] for r in once], [r["pmid"] for r in twice])
        for a, b in zip(once, twice, strict=True):
            self.assertAlmostEqual(a["score"] * 2, b["score"], places=12)

    def test_phrase_cross_column_not_matched(self):
        got = self.index.search("therapy-cancer", match_mode="and")
        ref = ref_search(self.db, "therapy-cancer", limit=100, match_mode="and")
        self.assertEqual([(r["pmid"], r["score"]) for r in got],
                         [(r["pmid"], r["score"]) for r in ref])
        self.assertEqual(got, [])

    def test_counters_separated(self):
        _rows, stats = self.index.search_with_stats("PD-1 cancer", 10, match_mode="or")
        self.assertGreater(stats.segments_evaluated, 0)
        self.assertGreaterEqual(stats.segments_evaluated, stats.segments_with_hits)
        self.assertEqual(stats.phrase_slots, 2)
        self.assertGreater(stats.postings_scanned, 0)
        self.assertGreater(stats.positions_examined, 0)

    def test_top_k_streams_scored_rows_and_preserves_exact_order(self):
        with mock.patch(
            "spark.segment_index.heapq.nsmallest",
            wraps=si.heapq.nsmallest,
        ) as select:
            rows, stats = self.index.search_with_stats(
                "cancer therapy", 2, match_mode="or"
            )

        self.assertTrue(select.called)
        self.assertEqual(select.call_args.args[0], 2)
        self.assertFalse(isinstance(select.call_args.args[1], list))
        reference = ref_search(
            self.db, "cancer therapy", limit=2, match_mode="or"
        )
        self.assertEqual(
            [(row["pmid"], row["score"]) for row in rows],
            [(row["pmid"], row["score"]) for row in reference],
        )
        full_reference = ref_search(
            self.db, "cancer therapy", limit=100, match_mode="or"
        )
        self.assertEqual(stats.candidate_docs, len(full_reference))
        self.assertEqual(len(rows), min(2, len(full_reference)))

    def test_rank_of_and_explain(self):
        rows = self.index.search("cancer therapy", match_mode="and")
        position = next(i for i, r in enumerate(rows, 1) if r["pmid"] == "100")
        rank = self.index.rank_of("cancer therapy", "100", match_mode="and")
        self.assertEqual(rank["rank"], position)
        explanation = self.index.explain("cancer therapy", "100", match_mode="and")
        self.assertEqual(explanation["rank"], position)
        self.assertEqual(len(explanation["contributions"]), 2)
        self.assertAlmostEqual(explanation["score"], rank["score"], places=12)

    def test_query_guards(self):
        with self.assertRaises(ValueError):
            self.index.search("")
        with self.assertRaises(ValueError):
            self.index.search("cancer", match_mode="bogus")
        with self.assertRaises(ValueError):
            self.index.search("cancer", limit=0)
        with self.assertRaises(ValueError):
            self.index.search("x " * 5000)

    def test_topk_parity_randomized(self):
        rows = random_rows(seed=7, n=60)
        db2 = self.root / "rand.sqlite"
        idx2 = self.root / "rand_index"
        make_db(db2, rows)
        si.build_segment_index(db2, idx2, segment_size=16)
        rng = random.Random(99)
        queries = ["cancer", "PD-1", "TNF-α", "sepsis shock risk", "therapy trial",
                   "the cancer of therapy", "x y", "cafe", "gene cell"]
        queries += [" ".join(rng.choice(WORDS) for _ in range(rng.randint(1, 4)))
                    for _ in range(40)]
        with si.SegmentIndex(idx2) as index:
            checks = 0
            for mode in ("and", "or", "narrow"):
                for q in queries:
                    try:
                        ref = ref_search(db2, q, limit=1000, match_mode=mode)
                    except ValueError:
                        with self.assertRaises(ValueError):
                            index.search(q, limit=1000, match_mode=mode)
                        continue
                    got = index.search(q, limit=1000, match_mode=mode)
                    self.assertEqual([(r["pmid"], r["score"]) for r in got],
                                     [(r["pmid"], r["score"]) for r in ref],
                                     msg=f"{mode}:{q}")
                    checks += 1
            self.assertGreater(checks, 100)

    def test_limit_truncation_matches(self):
        for limit in (1, 2, 5):
            got = self.index.search("cancer", limit=limit, match_mode="or")
            ref = ref_search(self.db, "cancer", limit=limit, match_mode="or")
            self.assertEqual([(r["pmid"], r["score"]) for r in got],
                             [(r["pmid"], r["score"]) for r in ref])


class TestComparisonHarness(unittest.TestCase):
    def setUp(self):
        import compare_segment_vs_reference as harness
        self.harness = harness
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_duplicate_qid_rejected(self):
        path = self.root / "q.csv"
        path.write_text("query_id,query_text\nq1,cancer\nq1,therapy\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "duplicate query_id"):
            self.harness.load_queries_csv(path)

    def test_duplicate_baseline_key_rejected(self):
        path = self.root / "b.json"
        path.write_text('{"q1": ["1"], "q1": ["2"]}', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "duplicate baseline key"):
            self.harness.load_baseline_json(path)

    def test_qid_alignment_mismatch(self):
        with self.assertRaisesRegex(ValueError, "QID set mismatch"):
            self.harness.check_qid_alignment(["q1", "q2"], ["q1"])

    def test_valid_load_and_alignment(self):
        path = self.root / "q.csv"
        path.write_text("query_id,query_text\nq1,cancer\nq2,therapy\n", encoding="utf-8")
        rows = self.harness.load_queries_csv(path)
        self.assertEqual([qid for qid, _ in rows], ["q1", "q2"])
        bpath = self.root / "b.json"
        bpath.write_text('{"q1": ["1"], "q2": []}', encoding="utf-8")
        baseline = self.harness.load_baseline_json(bpath)
        self.harness.check_qid_alignment([qid for qid, _ in rows], baseline.keys())

    def test_valid_judgments_load(self):
        path = self.root / "j.csv"
        path.write_text(
            "query_id,pmid,adjudication_label\nq1,111,R\nq1,222,N\nq2,333,U\n",
            encoding="utf-8",
        )
        judgments = self.harness.load_judgments_csv(path)
        self.assertEqual(judgments, {"q1": {"111": "R", "222": "N"}, "q2": {"333": "U"}})

    def test_duplicate_judgment_pair_rejected(self):
        path = self.root / "j.csv"
        # Same (query_id, pmid) twice: previously the second row silently
        # overwrote the first, dropping one adjudication without a trace.
        path.write_text(
            "query_id,pmid,adjudication_label\nq1,111,R\nq1,111,N\n",
            encoding="utf-8",
        )
        with self.assertRaisesRegex(ValueError, "duplicate judgment"):
            self.harness.load_judgments_csv(path)

    def test_judgment_missing_ids_rejected(self):
        path = self.root / "j.csv"
        path.write_text("query_id,pmid,adjudication_label\nq1,,R\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "missing query_id or pmid"):
            self.harness.load_judgments_csv(path)

    # -- parity report: candidates / ordering / scores are separated --------

    @staticmethod
    def _engine(full_rows, ranking=None):
        ranking = ranking or [pmid for pmid, _score in full_rows]
        return {"rankings": {"and": {"q1": ranking}},
                "full": {"and": {"q1": full_rows}},
                "latencies": {"and": [0.001]},
                "load_seconds": 0.0, "peak_rss_kb": 0, "index_bytes": 0,
                "counters": {}}

    _QUERY = [("q1", "cancer")]
    _JUDGMENTS = {"q1": {"1": "R"}}

    def test_parity_report_identical_engines_pass_all_groups(self):
        ref = self._engine([["1", -1.0], ["2", -2.0]])
        seg = self._engine([["1", -1.0], ["2", -2.0]])
        report = self.harness._parity_report(
            ref, seg, self._QUERY, self._JUDGMENTS, ["and"], 2)
        mode = report["modes"]["and"]
        self.assertEqual(mode["candidates"]["exact_set_match"], 1.0)
        self.assertEqual(mode["candidates"]["mean_jaccard"], 1.0)
        self.assertEqual(mode["candidates"]["range_mismatch_queries"], 0)
        self.assertEqual(mode["ordering"]["exact_rank_match"], 1.0)
        self.assertEqual(mode["ordering"]["full_order_match"], 1.0)
        self.assertEqual(mode["scores"]["exact_full_score_match"], 1.0)
        self.assertEqual(mode["scores"]["max_abs_score_delta"], 0.0)

    def test_parity_report_declares_range_mismatch_instead_of_truncating(self):
        ref = self._engine([["1", -1.0], ["2", -2.0]])
        seg = self._engine([["1", -1.0]])
        report = self.harness._parity_report(
            ref, seg, self._QUERY, self._JUDGMENTS, ["and"], 2)
        mode = report["modes"]["and"]
        self.assertEqual(mode["candidates"]["range_mismatch_queries"], 1)
        self.assertEqual(mode["candidates"]["mean_jaccard"], 0.5)
        self.assertEqual(mode["ordering"]["full_order_match"], 0.0)
        self.assertEqual(mode["candidates"]["reference_full_docs"], 2)
        self.assertEqual(mode["candidates"]["segment_full_docs"], 1)

    def test_parity_report_isolates_score_drift_from_ordering(self):
        ref = self._engine([["1", -1.0], ["2", -2.0]])
        seg = self._engine([["1", -1.5], ["2", -2.0]])
        report = self.harness._parity_report(
            ref, seg, self._QUERY, self._JUDGMENTS, ["and"], 2)
        mode = report["modes"]["and"]
        # Ordering is untouched while the scores group shows the drift.
        self.assertEqual(mode["candidates"]["range_mismatch_queries"], 0)
        self.assertEqual(mode["ordering"]["full_order_match"], 1.0)
        self.assertEqual(mode["scores"]["exact_full_score_match"], 0.0)
        self.assertAlmostEqual(mode["scores"]["max_abs_score_delta"], 0.5)
        self.assertEqual(mode["scores"]["compared_doc_pairs"], 2)


if __name__ == "__main__":
    unittest.main()


class TestHardeningV2(unittest.TestCase):
    def test_build_lock_excludes_concurrent_writer(self) -> None:
        if si.fcntl is None:
            self.skipTest("fcntl unavailable on this platform")
        import fcntl as _fcntl

        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "seg-index"
            lock_path = out_dir.with_name(f".{out_dir.name}.build.lock")
            with si._build_lock(out_dir):
                fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
                try:
                    with self.assertRaises(BlockingIOError):
                        _fcntl.flock(fd, _fcntl.LOCK_EX | _fcntl.LOCK_NB)
                finally:
                    os.close(fd)
            fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                _fcntl.flock(fd, _fcntl.LOCK_EX | _fcntl.LOCK_NB)
                _fcntl.flock(fd, _fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def test_deletion_ledger_leak_rejected_and_clean_ledger_recorded(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "spark.sqlite"
            make_db(db, [
                ("101", "sepsis biomarker", "lactate clearance cohort", '["Sepsis"]'),
                ("102", "cardiac fibrosis", "magnetic resonance study", '["Heart"]'),
            ])
            con = sqlite3.connect(db)
            try:
                con.execute(
                    "INSERT INTO deletion_ledger(pmid, source_file, deleted_at_utc) "
                    "VALUES(?, ?, ?)",
                    ("999", "pubmed_del.xml.gz", "2026-12-28T00:00:00Z"),
                )
                con.commit()
            finally:
                con.close()

            out = Path(tmp) / "seg-ok"
            manifest = si.build_segment_index(db, out, segment_size=2)
            self.assertEqual(manifest["stats"]["deletion_ledger_count"], 1)

            con = sqlite3.connect(db)
            try:
                con.execute(
                    "INSERT INTO deletion_ledger(pmid, source_file, deleted_at_utc) "
                    "VALUES(?, ?, ?)",
                    ("101", "pubmed_del.xml.gz", "2026-12-28T00:00:00Z"),
                )
                con.commit()
            finally:
                con.close()

            with self.assertRaises(si.BuildError):
                si.build_segment_index(db, Path(tmp) / "seg-bad", segment_size=2)

    def test_schema_v3_database_builds_and_matches_fts5(self) -> None:
        from spark.ingest import ingest_file
        from spark.schema_v3 import migrate_to_v3

        xml = (
            '<?xml version="1.0" encoding="utf-8"?><PubmedArticleSet>'
            "<PubmedArticle><MedlineCitation><PMID>10</PMID><Article>"
            "<ArticleTitle>sepsis lactate</ArticleTitle>"
            "<Abstract><AbstractText>early resuscitation cohort</AbstractText></Abstract>"
            "</Article><MeshHeadingList><MeshHeading><DescriptorName>Sepsis</DescriptorName>"
            "</MeshHeading></MeshHeadingList></MedlineCitation></PubmedArticle>"
            "<PubmedArticle><MedlineCitation><PMID>20</PMID><Article>"
            "<ArticleTitle>sepsis lactate</ArticleTitle>"
            "<Abstract><AbstractText>early resuscitation cohort</AbstractText></Abstract>"
            "</Article><MeshHeadingList><MeshHeading><DescriptorName>Sepsis</DescriptorName>"
            "</MeshHeading></MeshHeadingList></MedlineCitation></PubmedArticle>"
            "<PubmedArticle><MedlineCitation><PMID>30</PMID><Article>"
            "<ArticleTitle>cardiac arrest</ArticleTitle>"
            "<Abstract><AbstractText>hypothermia randomized trial</AbstractText></Abstract>"
            "</Article><MeshHeadingList><MeshHeading><DescriptorName>Heart</DescriptorName>"
            "</MeshHeading></MeshHeadingList></MedlineCitation></PubmedArticle>"
            "</PubmedArticleSet>"
        )
        with tempfile.TemporaryDirectory() as tmp:
            xml_path = Path(tmp) / "pubmed_sample.xml"
            xml_path.write_text(xml, encoding="utf-8")
            db = Path(tmp) / "spark_v3.sqlite"
            ingest_file(xml_path, db)
            migrate_to_v3(db, vacuum=False)
            out = Path(tmp) / "seg-v3"
            manifest = si.build_segment_index(db, out, segment_size=2)
            self.assertEqual(manifest["stats"]["n_docs"], 3)
            with si.SegmentIndex(out) as idx:
                got = idx.search("sepsis lactate", limit=5, match_mode="or")
                ref = ref_search(db, "sepsis lactate", limit=5, match_mode="or")
                self.assertEqual([r["pmid"] for r in got], [r["pmid"] for r in ref])
                for r_got, r_ref in zip(got, ref, strict=True):
                    self.assertAlmostEqual(r_got["score"], r_ref["score"], places=12)


class TestCorpusBinding(TempCase):
    """P0-1 (2026-12-30 review): the index must prove it matches its database.

    The builder records the shared corpus identity (the ``pmid``/
    ``content_sha256`` stream hashed by ``spark.hybrid.lexical_corpus_identity``)
    in ``source.corpus_sha256``; :class:`si.SegmentIndex` fails closed when a
    caller pins an identity the manifest cannot prove.
    """

    def test_build_records_the_shared_corpus_identity(self) -> None:
        from spark.hybrid import lexical_corpus_identity

        manifest = self.build()
        # Drift-pinning: the builder's recorded identity must be byte-identical
        # to the query-time identity, or binding would silently diverge.
        self.assertEqual(
            manifest["source"]["corpus_sha256"],
            lexical_corpus_identity(self.db),
        )

    def test_matching_binding_loads_and_searches(self) -> None:
        from spark.hybrid import lexical_corpus_identity

        self.build()
        with si.SegmentIndex(
            self.idx, expect_corpus_sha256=lexical_corpus_identity(self.db)
        ) as index:
            self.assertEqual(index.n_docs, len(simple_rows()))

    def test_mismatched_binding_fails_closed(self) -> None:
        self.build()
        with self.assertRaisesRegex(
            si.CorpusIdentityMismatchError, "built over corpus"
        ):
            si.SegmentIndex(self.idx, expect_corpus_sha256="0" * 64)

    def test_blank_expected_identity_is_refused(self) -> None:
        self.build()
        with self.assertRaisesRegex(ValueError, "non-empty string"):
            si.SegmentIndex(self.idx, expect_corpus_sha256="   ")

    def test_manifest_without_binding_field_fails_closed(self) -> None:
        from spark.hybrid import lexical_corpus_identity

        self.build()
        tamper_manifest(
            self.idx, lambda manifest: manifest["source"].pop("corpus_sha256")
        )
        with self.assertRaisesRegex(
            si.CorpusIdentityMismatchError, "corpus_sha256 missing"
        ):
            si.SegmentIndex(
                self.idx, expect_corpus_sha256=lexical_corpus_identity(self.db)
            )

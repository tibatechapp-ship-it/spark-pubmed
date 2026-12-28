"""Independent tests for the grouped mmap segment index.

Every test builds its own tiny corpus through SPARK's official ingest path
(small PubMed XML files), so the tests are hermetic and independent of any
external data. Corruptions are applied surgically to on-disk NPY files and
must fail closed on load.
"""
from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path

import pytest

from spark.retrieval import search as fts5_search
from spark.segment_index import (
    SegmentIndex,
    _decode_docsize,
    build_segment_index,
    check_qids_match,
    qids_to_map,
    tokenize,
)

WORDS = [
    "cancer", "therapy", "patients", "clinical", "trial", "blood", "cells",
    "gene", "expression", "tumor", "risk", "study", "treatment", "data",
    "dose", "naive-cafe", "COVID", "alpha-beta",
]


def make_xml(path: Path, docs: list[tuple[int, str, str]]) -> None:
    parts = ['<?xml version="1.0" encoding="UTF-8"?>\n<PubmedArticleSet>\n']
    for pmid, title, abstract in docs:
        parts.append(
            "  <PubmedArticle><MedlineCitation>"
            f"<PMID>{pmid}</PMID>"
            "<Article>"
            f"<ArticleTitle>{title}</ArticleTitle>"
            f"<Abstract><AbstractText>{abstract}</AbstractText></Abstract>"
            "</Article></MedlineCitation>"
            "</PubmedArticle>\n"
        )
    parts.append("</PubmedArticleSet>\n")
    path.write_text("".join(parts), encoding="utf-8")


def make_corpus(database: Path, docs: list[tuple[int, str, str]]) -> Path:
    database.parent.mkdir(parents=True, exist_ok=True)
    xml = database.parent / "corpus.xml"
    make_xml(xml, docs)
    from spark.ingest import ingest_file

    ingest_file(xml, database)
    return database


def sample_docs(count: int, start: int = 100000) -> list[tuple[int, str, str]]:
    import random

    rng = random.Random(20261228)
    docs = []
    for index in range(count):
        pmid = start + index * 7 + rng.randint(0, 3)
        title = " ".join(rng.choice(WORDS) for _ in range(rng.randint(4, 9)))
        abstract = " ".join(rng.choice(WORDS) for _ in range(rng.randint(30, 120)))
        if index % 7 == 0:
            abstract += " café naïve Straße α-lipoprotein."
        docs.append((pmid, title, abstract))
    docs.sort(key=lambda item: item[0])
    return docs


# --------------------------------------------------------------------- 1
def test_01_happy_path_build_and_load(tmp_path: Path) -> None:
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    manifest = build_segment_index(database, output, segment_docs=50)
    assert manifest["docs_count"] == 120
    assert manifest["segment_count"] == 3
    index = SegmentIndex.load(output, verify_checksums=True)
    assert index.manifest["docs_count"] == 120
    rows = index.search("cancer therapy", limit=10, match_mode="or")
    assert rows and all(row["score"] < 0 for row in rows)
    assert [row["rank"] for row in rows] == list(range(1, len(rows) + 1))


# --------------------------------------------------------------------- 2
def test_02_failed_build_preserves_previous_index(tmp_path: Path, monkeypatch) -> None:
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)
    previous_manifest = json.loads((output / "manifest.json").read_text())

    import spark.segment_index as seg

    # A tokenizer divergence at document 60 must abort the rebuild cleanly.
    real_tokenize = seg.tokenize
    seen = {"count": 0}

    def lying_tokenize(text: str) -> list[str]:
        seen["count"] += 1
        tokens = real_tokenize(text)
        if seen["count"] == 200:  # inside the second segment's stream
            return tokens + ["phantom"]
        return tokens

    monkeypatch.setattr(seg, "tokenize", lying_tokenize)
    with pytest.raises(ValueError, match="tokenizer divergence"):
        build_segment_index(database, output, segment_docs=50)
    monkeypatch.undo()

    after = json.loads((output / "manifest.json").read_text())
    assert after == previous_manifest
    assert not any(path.name.startswith(".index.staging") for path in tmp_path.iterdir())
    assert not any(path.name.startswith(".index.backup") for path in tmp_path.iterdir())
    SegmentIndex.load(output)


# --------------------------------------------------------------------- 3
def test_03_rename_failure_rolls_back(tmp_path: Path, monkeypatch) -> None:
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)
    previous_bytes = (output / "manifest.json").read_bytes()

    real_rename = os.rename
    calls = {"count": 0}

    def failing_rename(src, dst):
        calls["count"] += 1
        if calls["count"] == 2 and str(dst) == str(output):
            raise OSError(28, "simulated ENOSPC")
        return real_rename(src, dst)

    monkeypatch.setattr("spark.segment_index.os.rename", failing_rename)
    with pytest.raises(RuntimeError, match="previous index restored"):
        build_segment_index(database, output, segment_docs=50)
    monkeypatch.undo()
    assert (output / "manifest.json").read_bytes() == previous_bytes
    SegmentIndex.load(output)
    assert not any(path.name.startswith(".index.backup") for path in tmp_path.iterdir())


# ------------------------------------------------------- corruption harness
def corrupt(output: Path, relative: str, mutate) -> None:
    path = output / relative
    data = bytearray(path.read_bytes())
    mutate(data)
    path.write_bytes(bytes(data))


def expect_load_failure(output: Path, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        SegmentIndex.load(output, verify_checksums=True)


# --------------------------------------------------------------------- 4
@pytest.mark.parametrize(
    "relative",
    [
        "segment-000000/postings_docid.npy",
        "segment-000000/postings_tf.npy",
        "segment-000000/term_offsets.npy",
        "segment-000000/doclens.npy",
        "segment-000000/pmids.npy",
        "doclens.npy",
        "pmids.npy",
    ],
)
def test_04_corrupted_npy_files_fail_closed(tmp_path: Path, relative: str) -> None:
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)
    corrupt(output, relative, lambda data: data.__setitem__(slice(200, 260), b"\x00" * 60))
    expect_load_failure(output, "checksum mismatch")


def test_04b_terms_blob_corruption(tmp_path: Path) -> None:
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)
    corrupt(
        output,
        "segment-000000/terms_blob.bin",
        lambda data: data.__setitem__(slice(10, 14), b"zzzz"),
    )
    expect_load_failure(output, "checksum mismatch")


# --------------------------------------------------------------------- 5
def test_05_non_monotone_offsets_fail(tmp_path: Path) -> None:
    """Bypass checksums to exercise the structural checks themselves."""
    import numpy as np

    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)
    path = output / "segment-000000" / "term_offsets.npy"
    offsets = np.load(path)
    offsets[5] = offsets[3]  # regression -> non-monotone
    np.save(path, offsets)
    with pytest.raises(ValueError, match="term_offsets are not monotone"):
        SegmentIndex.load(output, verify_checksums=False)


# --------------------------------------------------------------------- 6
def test_06_invalid_tf_values_fail(tmp_path: Path) -> None:
    import numpy as np

    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)
    path = output / "segment-000000" / "postings_tf.npy"
    tf = np.load(path)
    tf[0] = 0  # zero TF is invalid
    np.save(path, tf)
    with pytest.raises(ValueError, match="zero .or invalid. TF value"):
        SegmentIndex.load(output, verify_checksums=False)


def test_06b_tf_overflow_rejected_at_build(tmp_path: Path) -> None:
    import spark.segment_index as seg

    build = seg._SegmentBuild()
    with pytest.raises(ValueError, match="uint16"):
        build.add_document({"word": 70_000}, 0)


# --------------------------------------------------------------------- 7
def test_07_delta_out_of_range_fails(tmp_path: Path) -> None:
    import numpy as np

    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)
    path = output / "segment-000000" / "postings_docid.npy"
    postings = np.load(path)
    postings[3] = 999_999  # decoded id beyond the segment doc range
    np.save(path, postings)
    with pytest.raises(ValueError, match="decoded doc id out of segment range"):
        SegmentIndex.load(output, verify_checksums=False)


def test_07b_non_increasing_deltas_fail(tmp_path: Path) -> None:
    import numpy as np

    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)
    path = output / "segment-000000" / "postings_docid.npy"
    postings = np.load(path)
    postings[3] = 0  # zero delta -> duplicate doc inside one posting list
    np.save(path, postings)
    with pytest.raises(ValueError, match="strictly increasing"):
        SegmentIndex.load(output, verify_checksums=False)


# --------------------------------------------------------------------- 8
def test_08_duplicate_pmid_rejected(tmp_path: Path, monkeypatch) -> None:
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(60))
    output = tmp_path / "index"

    import spark.segment_index as seg

    real_iter = seg._iter_documents
    docs = list(real_iter(database))

    def duplicating_iter(db):
        yielded = 0
        for item in docs:
            yield item
            yielded += 1
            if yielded == 3:
                yield item  # duplicate PMID mid-stream

    monkeypatch.setattr(seg, "_iter_documents", duplicating_iter)
    with pytest.raises(ValueError, match="duplicate or unsorted PMID"):
        build_segment_index(database, output, segment_docs=20)


# --------------------------------------------------------------------- 9
def test_09_duplicate_vocabulary_fails(tmp_path: Path) -> None:
    import numpy as np

    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)
    blob_path = output / "segment-000000" / "terms_blob.bin"
    offsets_path = output / "segment-000000" / "term_byte_offsets.npy"
    blob_bytes = blob_path.read_bytes()
    offsets = np.load(offsets_path)
    terms = [
        blob_bytes[int(offsets[i]) : int(offsets[i + 1])].decode("utf-8")
        for i in range(len(offsets) - 1)
    ]
    terms[1] = terms[2]  # duplicate vocabulary entry (both non-empty)
    new_blob = "".join(terms).encode("utf-8")
    blob_path.write_bytes(new_blob)
    lengths = [len(term.encode("utf-8")) for term in terms]
    rebuilt = np.zeros(len(terms) + 1, dtype=np.uint64)
    rebuilt[1:] = np.cumsum(lengths)
    np.save(offsets_path, rebuilt)
    with pytest.raises(ValueError, match="strictly ascending"):
        SegmentIndex.load(output, verify_checksums=False)


# -------------------------------------------------------------------- 10
def test_10_df_postings_mismatch_fails(tmp_path: Path) -> None:

    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)
    manifest = json.loads((output / "manifest.json").read_text())
    manifest["segments"][0]["postings"] += 7  # DF/offset bookkeeping diverges
    (output / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="manifest postings count"):
        SegmentIndex.load(output, verify_checksums=False)


def test_10b_term_offsets_gap_fails(tmp_path: Path) -> None:
    import numpy as np

    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)
    path = output / "segment-000000" / "term_offsets.npy"
    offsets = np.load(path)
    offsets[-1] += 5  # tail no longer covers the postings arrays
    np.save(path, offsets)
    with pytest.raises(ValueError, match="do not cover the postings arrays"):
        SegmentIndex.load(output, verify_checksums=False)


# -------------------------------------------------------------------- 11
def test_11_inconsistent_manifest_rejected(tmp_path: Path) -> None:
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(120))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=50)

    base = json.loads((output / "manifest.json").read_text())
    cases = [
        ("unsupported index format", lambda m: m.update(format="other/v9")),
        ("bm25", lambda m: m.update(bm25={"k1": 0.9, "b": 0.9})),
        ("docs_count", lambda m: m.update(docs_count=12345)),
        ("segment_count", lambda m: m.update(segment_count=99)),
        ("total_tokens", lambda m: m.update(total_tokens=1)),
        ("missing checksums", lambda m: m.pop("sha256")),
    ]
    for message, mutate in cases:
        manifest = json.loads(json.dumps(base))
        mutate(manifest)
        (output / "manifest.json").write_text(json.dumps(manifest))
        pattern = {
            "missing checksums": "sha256",
            "docs_count": "inconsistent with manifest",
        }.get(message, message)
        with pytest.raises(ValueError, match=pattern):
            SegmentIndex.load(output, verify_checksums=True)
    (output / "manifest.json").write_text(json.dumps(base))
    SegmentIndex.load(output)


# -------------------------------------------------------------------- 12
def test_12_qid_duplicates_and_mismatches_fail() -> None:
    rows = [{"query_id": "q1", "text": "a"}, {"query_id": "q1", "text": "b"}]
    with pytest.raises(ValueError, match="duplicate query_id"):
        qids_to_map(rows)
    empty_rows = [{"query_id": "q1", "text": "a"}, {"query_id": "", "text": "c"}]
    with pytest.raises(ValueError, match="usable query_id"):
        qids_to_map(empty_rows)
    with pytest.raises(ValueError, match="diverge"):
        check_qids_match(["q1", "q2"], ["q1", "q3"])
    with pytest.raises(ValueError, match="duplicate QIDs"):
        check_qids_match(["q1", "q1"], ["q1"])
    check_qids_match(["q1", "q2"], ["q2", "q1"])  # equal sets pass


# -------------------------------------------------------------------- 13
def test_13_empty_query_results_and_separated_counters(tmp_path: Path) -> None:
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(60))
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=30)
    index = SegmentIndex.load(output)
    rows = index.search("xyzzynotpresent", limit=10, match_mode="or")
    assert rows == []
    stats = index.last_stats.as_dict()
    assert stats["segments_with_results"] == 0
    assert stats["matched_terms"] == 0
    assert stats["posting_lists_scanned"] == 0
    assert stats["segments_evaluated"] == index.manifest["segment_count"]
    with pytest.raises(ValueError, match="must be between 1 and"):
        index.search("cancer", limit=0, match_mode="or")
    with pytest.raises(ValueError, match="query must not be empty"):
        index.search("   ", match_mode="or")


# -------------------------------------------------------------------- 14
def test_14_bm25_tie_is_deterministic(tmp_path: Path) -> None:
    docs = [
        (100000, "cancer therapy outcomes", "patients studied"),
        (100005, "cancer therapy outcomes", "patients studied"),
        (100050, "cancer therapy outcomes", "patients studied"),
    ]
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", docs)
    output = tmp_path / "index"
    build_segment_index(database, output)
    index = SegmentIndex.load(output)
    rows = index.search("cancer", limit=10, match_mode="or")
    assert [row["pmid"] for row in rows] == ["100000", "100005", "100050"]
    scores = {row["score"] for row in rows}
    assert len(scores) == 1  # identical documents -> identical scores
    ref_rows = fts5_search(database, "cancer", limit=10, match_mode="and")
    assert [str(row["pmid"]) for row in ref_rows] == ["100000", "100005", "100050"]


# -------------------------------------------------------------------- 15
def test_15_topk_and_ranks_match_reference_engine(tmp_path: Path) -> None:
    docs = sample_docs(150)
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", docs)
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=40)  # multi-segment merge
    index = SegmentIndex.load(output)
    for query in ("cancer therapy", "patients clinical data", "gene expression risk",
                  "COVID", "dose study treatment blood", "alpha"):
        ref_rows = fts5_search(database, query, limit=100, match_mode="or")
        seg_rows = index.search(query, limit=100, match_mode="or")
        assert [str(r["pmid"]) for r in ref_rows] == [str(r["pmid"]) for r in seg_rows]
        assert all(
            float(a["score"]) == float(b["score"]) for a, b in zip(ref_rows, seg_rows, strict=False)
        )
    # strict AND mode matches the frozen baseline byte-identically
    for query in ("cancer therapy", "patients clinical data"):
        ref_rows = fts5_search(database, query, limit=100, match_mode="and")
        seg_rows = index.search(query, limit=100, match_mode="and")
        assert [str(r["pmid"]) for r in ref_rows] == [str(r["pmid"]) for r in seg_rows]


# ------------------------------------------------------------- unit tests
def test_docsize_varint_decoding() -> None:
    # 00 | 16 | 81 0e | 14  ->  pmid 0, title 16, abstract 142, mesh 20
    assert _decode_docsize(bytes.fromhex("0010810e14")) == (16, 142, 20)
    with pytest.raises(ValueError, match="UNINDEXED"):
        _decode_docsize(bytes.fromhex("05108e0114"))


def test_tokenizer_matches_fts5_unicode61() -> None:
    def fts_tokens(text: str) -> list[str]:
        connection = sqlite3.connect(":memory:")
        connection.execute("CREATE VIRTUAL TABLE d USING fts5(t, tokenize='unicode61')")
        connection.execute("INSERT INTO d VALUES(?)", (text,))
        connection.execute("CREATE VIRTUAL TABLE v USING fts5vocab(d, 'instance')")
        rows = connection.execute("SELECT term, offset FROM v WHERE doc=1").fetchall()
        connection.close()
        rows.sort(key=lambda row: row[1])
        return [term for term, _offset in rows]

    battery = [
        "Cancer CANCER cAnCeR", "café naïve résumé", "pd-1 co-payment x-ray",
        "don't patient's", "phase3 2019 3.5mg", "snake_case foo_bar",
        "Straße STRASSE groß", "السرطان العلاج", "癌治療 cancer", "and/or mg/kg",
        '{"term": "Neoplasms"}', "R&D AT&T", "smile 🙂 test", "α β γ μ Ω Δ",
        "≥50 mg/ml ±5%", "État étude ÉCOLE", "ﬁle ligature", "Ⅻ roman", "½ half",
        "x⁴ superscript", "é combining é", "علاجَ fatha", "COVID-19 SARS-CoV-2",
        "p<0.05", "𝐀𝐛𝐜 math", "𐐀 deseret", "test\u0301ing", "\u0301lead",
    ]
    for text in battery:
        assert tokenize(text) == fts_tokens(text), text


# ------------------------------------------------------------- hybrid path
def test_hybrid_score_candidates_matches_search(tmp_path: Path) -> None:
    docs = sample_docs(150)
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", docs)
    output = tmp_path / "index"
    build_segment_index(database, output, segment_docs=40)
    index = SegmentIndex.load(output)
    query = "cancer therapy patients"
    ref_rows = fts5_search(database, query, limit=1000, match_mode="or")
    candidates = [int(row["pmid"]) for row in ref_rows]
    hybrid = index.score_candidates(query, candidates, match_mode="or", limit=100)
    pure = index.search(query, limit=100, match_mode="or")
    assert [row["pmid"] for row in hybrid] == [row["pmid"] for row in pure]
    assert all(a["score"] == b["score"] for a, b in zip(hybrid, pure, strict=False))
    # candidates outside the index are ignored, not an error
    hybrid = index.score_candidates("cancer", candidates + [999999999], match_mode="or")
    assert hybrid


def test_and_mode_with_repeated_tokens(tmp_path: Path) -> None:
    docs = [
        (200001, "cancer biomarkers", "single occurrence of serum"),
        (200002, "cancer cancer biomarkers", "serum serum levels vary"),
    ]
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", docs)
    output = tmp_path / "index"
    build_segment_index(database, output)
    index = SegmentIndex.load(output)
    seg_rows = index.search("cancer cancer", limit=10, match_mode="and")
    ref_rows = fts5_search(database, "cancer cancer", limit=10, match_mode="and")
    # FTS5 AND of two identical phrases matches documents containing the term
    # once; the bitmask implementation must agree.
    assert [str(r["pmid"]) for r in seg_rows] == [str(r["pmid"]) for r in ref_rows]


def test_multi_token_phrase_fails_closed(tmp_path: Path) -> None:
    database = make_corpus(tmp_path / "db" / "spark.sqlite3", sample_docs(60))
    output = tmp_path / "index"
    build_segment_index(database, output)
    index = SegmentIndex.load(output)
    with pytest.raises(ValueError, match="multi-token phrase"):
        index.search("don't panic", match_mode="or")

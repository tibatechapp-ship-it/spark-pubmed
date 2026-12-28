"""Grouped mmap segment index with exact SQLite FTS5 BM25 replication.

This module implements the ``Grouped mmap Segments + Top-K`` experiment: an
on-disk posting index split into doc-range segments whose arrays are memory
mapped, with a query engine that reproduces the reference engine
(:mod:`spark.retrieval`, SQLite FTS5) score-for-score and rank-for-rank.

Exactness contract
------------------
The reference engine ranks with ``ORDER BY bm25(docs_fts), d.pmid``. SQLite
3.55's ``bm25()`` (``ext/fts5/fts5_aux.c``) computes, per row::

    score_i = idf_i * ( f_i * (k1 + 1.0) ) /
              ( f_i + k1 * (1 - b + b * D / avgdl) )
    idf_i   = log( (N - n_i + 0.5) / (n_i + 0.5) ),  clamped to 1e-6 when <= 0
    bm25    = -1.0 * sum_i score_i

with ``k1 = 1.2``, ``b = 0.75``, ``f_i`` = phrase instances in the row across
the indexed columns, ``D`` = total tokens of the row (UNINDEXED columns
contribute zero), ``avgdl = totalTokens / N`` over the whole table, and ``n_i``
= number of rows containing phrase ``i``. This module replicates every step
with the same IEEE-754 double operations in the same order, and ties are
broken by ascending PMID text exactly like ``ORDER BY d.pmid``. Build time
verifies the tokenizer against the source FTS5 ``%_docsize`` table for every
document, so a tokenization divergence cannot silently enter the index.

Safety contract
---------------
Builds run in a staging directory that is validated in full before the
manifest is written (manifest last); promotion is a pair of renames with
rollback, so a failed rename or a failed build always leaves the previous
index untouched. Input/output path overlap and overwriting source data are
rejected explicitly.

Known limitations (fail closed): only single-token phrases are supported;
multi-token phrase queries (adjacency matching) raise ``ValueError`` instead
of returning silently wrong ranks. MeSH expansion is out of scope.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import shutil
import sqlite3
import tempfile
from array import array
from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

try:
    import numpy as np
except ImportError as exc:  # pragma: no cover - exercised only without numpy
    raise RuntimeError(
        "Install the optional SPARK segment-index dependencies (numpy) before "
        "using spark.segment_index"
    ) from exc

from spark._unicode61_tables import (  # machine-generated; see that module
    FOLD_EXCEPTIONS,
    SEPARATOR_RANGES,
)
from spark.retrieval import GENERIC_QUERY_WORDS, _generic_lookup_form

FORMAT = "spark.segment-index/v1"
REFERENCE_BM25 = {"k1": 1.2, "b": 0.75}
DEFAULT_SEGMENT_DOCS = 50_000
TOKENIZED_FIELDS = ("title", "abstract", "mesh")
MAX_PMID = 2**32 - 1
MAX_TF = 0xFFFF
PMID_DUP_CHECK_BATCH = 100_000

_SEGMENT_NPY = (
    ("term_byte_offsets.npy", np.uint64),
    ("term_offsets.npy", np.int64),
    ("postings_docid.npy", np.uint32),
    ("postings_tf.npy", np.uint16),
    ("doclens.npy", np.uint32),
    ("pmids.npy", np.uint32),
    ("pmid_lens.npy", np.uint8),
)

# unicode61 tokenizer, extracted from the linked SQLite build (see
# _unicode61_tables.py for the generation procedure and provenance).
# Separators are the complement of the recorded ranges; folding is the
# identity except for the recorded exceptions (empty folded form = vanish).
def _separator_class() -> re.Pattern[str]:
    parts: list[str] = []
    for start, end in SEPARATOR_RANGES:
        if start == end:
            parts.append(re.escape(chr(start)))
        else:
            parts.append(f"{re.escape(chr(start))}-{re.escape(chr(end))}")
    parts.append("\x00")
    return re.compile("[" + "".join(parts) + "]")


_SEP_RE = _separator_class()
_FOLD_TABLE = dict(FOLD_EXCEPTIONS)


def tokenize(text: str) -> list[str]:
    """Tokenize exactly like the FTS5 default ``unicode61`` tokenizer.

    The separator/fold tables were extracted from the linked SQLite build by
    probing every BMP codepoint and a verified sample above it, then checked
    against the C source tables (Deseret +40, no NFKD, combining marks
    U+0300..U+036F vanish). Build time additionally verifies per-document
    token counts against the source FTS5 docsize table.
    """
    tokens: list[str] = []
    for run in _SEP_RE.split(text):
        folded = run.translate(_FOLD_TABLE)
        if folded:
            tokens.append(folded)
    return tokens


def _fail(message: str) -> None:
    raise ValueError(message)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _fsync_file(path: Path) -> None:
    handle = os.open(path, os.O_RDONLY)
    try:
        os.fsync(handle)
    finally:
        os.close(handle)


def _fsync_directory(path: Path) -> None:
    if os.name != "posix":
        return
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _write_and_fsync(path: Path, writer) -> None:
    with path.open("wb") as stream:
        writer(stream)
        stream.flush()
        os.fsync(stream.fileno())


def _decode_docsize(blob: bytes) -> tuple[int, int, int]:
    """Decode the varint per-column token counts of a FTS5 docsize row.

    FTS5 uses SQLite's big-endian 7-bit-group varints (most significant group
    first). Returns the (title, abstract, mesh) counts; the first entry of the
    stored row is the UNINDEXED pmid column and must always be zero tokens.
    """
    counts: list[int] = []
    value = 0
    for byte in blob:
        value = (value << 7) | (byte & 0x7F)
        if byte & 0x80:
            continue
        counts.append(value)
        value = 0
    if len(counts) != 4:
        _fail(f"unexpected docsize column count {len(counts)} (expected 4)")
    if counts[0] != 0:
        _fail("docsize reports tokens for the UNINDEXED pmid column")
    return counts[1], counts[2], counts[3]


def _iter_documents(
    database: str | Path,
) -> Iterator[tuple[str, str, str, str, tuple[int, int, int]]]:
    """Yield (pmid, title, abstract, mesh_json, fts5_docsize_counts) in rowid order.

    The docsize counts come from the source FTS5 table itself and are the
    build-time proof that :func:`tokenize` matches unicode61 for every
    document: the builder compares them with its own per-field counts.
    """
    path = Path(database)
    if not path.is_file():
        _fail(f"source database not found: {path}")
    uri = f"file:{path}?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as connection:
        tables = {
            name
            for (name,) in connection.execute(
                "SELECT name FROM sqlite_master WHERE type IN ('table','view')"
            )
        }
        if "docs" not in tables:
            _fail("source database has no docs table; run 'spark ingest' first")
        if "docs_fts_docsize" not in tables:
            _fail(
                "source database lacks docs_fts_docsize; the build requires the "
                "FTS5 docsize table as tokenizer ground truth"
            )
        cursor = connection.execute(
            "SELECT d.pmid, d.title, d.abstract, d.mesh_json, s.sz "
            "FROM docs AS d JOIN docs_fts_docsize AS s ON s.id = CAST(d.pmid AS INTEGER) "
            "ORDER BY CAST(d.pmid AS INTEGER)"
        )
        for pmid, title, abstract, mesh_json, blob in cursor:
            if not isinstance(pmid, str) or not pmid.isdigit():
                _fail(f"non-canonical pmid in docs: {pmid!r}")
            if int(pmid) > MAX_PMID:
                _fail(f"pmid {pmid} exceeds the 32-bit identifier range")
            yield pmid, title or "", abstract or "", mesh_json or "", _decode_docsize(blob)


@dataclass
class _SegmentBuild:
    """Accumulated postings for one doc-range segment (memory bounded)."""

    term_ids: dict[str, int]
    flat_term: array
    flat_doc: array
    flat_tf: array
    doc_count: int

    def __init__(self) -> None:
        self.term_ids = {}
        self.flat_term = array("I")
        self.flat_doc = array("I")
        self.flat_tf = array("H")
        self.doc_count = 0

    def add_document(self, counts: dict[str, int], local_doc: int) -> None:
        for term, tf in counts.items():
            if tf > MAX_TF:
                _fail(f"term frequency {tf} exceeds the uint16 posting range")
            term_id = self.term_ids.get(term)
            if term_id is None:
                term_id = len(self.term_ids)
                self.term_ids[term] = term_id
            self.flat_term.append(term_id)
            self.flat_doc.append(local_doc)
            self.flat_tf.append(tf)
        self.doc_count += 1


def _serialize_segment(
    build: _SegmentBuild,
    doclens: np.ndarray,
    pmids: np.ndarray,
    directory: Path,
) -> dict[str, Any]:
    """Serialize one segment directory and return its manifest entry."""
    directory.mkdir(parents=True)
    sorted_terms = sorted(build.term_ids)
    term_blob = "".join(sorted_terms).encode("utf-8")
    byte_offsets = np.zeros(len(sorted_terms) + 1, dtype=np.uint64)
    cursor = 0
    for new_id, term in enumerate(sorted_terms):
        cursor += len(term.encode("utf-8"))
        byte_offsets[new_id + 1] = cursor
    if cursor != len(term_blob):
        _fail("term blob length mismatch")

    term_array = np.asarray(build.flat_term, dtype=np.uint32)
    doc_array = np.asarray(build.flat_doc, dtype=np.uint32)
    tf_array = np.asarray(build.flat_tf, dtype=np.uint16)

    # Remap build-order term ids to lexicographic term order FIRST, then sort
    # by (term, doc): the posting sequence must be grouped in the same order
    # the term_offsets table is built from, otherwise every term slice would
    # point into another term's postings.
    remapping = np.empty(len(sorted_terms), dtype=np.uint32)
    for new_id, term in enumerate(sorted_terms):
        remapping[build.term_ids[term]] = new_id
    term_array = remapping[term_array]
    order = np.lexsort((doc_array, term_array))
    term_array = term_array[order]
    doc_array = doc_array[order]
    tf_array = tf_array[order]
    del order

    term_offsets = np.zeros(len(sorted_terms) + 1, dtype=np.int64)
    term_offsets[1:] = np.cumsum(np.bincount(term_array, minlength=len(sorted_terms)))

    delta = np.empty(doc_array.size, dtype=np.uint32)
    for term_id in range(len(sorted_terms)):
        start, end = int(term_offsets[term_id]), int(term_offsets[term_id + 1])
        if end == start:
            continue
        docs = doc_array[start:end]
        delta[start] = docs[0]
        if end - start > 1:
            delta[start + 1 : end] = np.diff(docs)

    _write_and_fsync(directory / "terms_blob.bin", lambda s: s.write(term_blob))
    _write_and_fsync(directory / "term_byte_offsets.npy", lambda s: np.save(s, byte_offsets))
    _write_and_fsync(directory / "term_offsets.npy", lambda s: np.save(s, term_offsets))
    _write_and_fsync(directory / "postings_docid.npy", lambda s: np.save(s, delta))
    _write_and_fsync(directory / "postings_tf.npy", lambda s: np.save(s, tf_array))
    _write_and_fsync(directory / "doclens.npy", lambda s: np.save(s, doclens))
    _write_and_fsync(directory / "pmids.npy", lambda s: np.save(s, pmids))
    pmid_lens = np.asarray([len(str(int(p))) for p in pmids.tolist()], dtype=np.uint8)
    _write_and_fsync(directory / "pmid_lens.npy", lambda s: np.save(s, pmid_lens))
    return {
        "name": directory.name,
        "docs": int(build.doc_count),
        "terms": len(sorted_terms),
        "postings": int(doc_array.size),
        "segment_tokens": int(doclens.sum()),
    }


def build_segment_index(
    database: str | Path,
    output_dir: str | Path,
    *,
    segment_docs: int = DEFAULT_SEGMENT_DOCS,
) -> dict[str, Any]:
    """Build the segment index from a SPARK SQLite store, safely.

    The index materializes in a staging directory, is fully validated, and
    only then becomes visible through the manifest (written last). A previous
    index is preserved on any failure, including a failed promotion rename,
    which is rolled back from a backup instead of losing the old generation.
    """
    if not isinstance(segment_docs, int) or isinstance(segment_docs, bool) or segment_docs < 1:
        _fail("segment_docs must be a positive integer")
    source = Path(database).resolve()
    target = Path(output_dir).resolve()
    if source == target:
        _fail("output directory must not be the source database")
    if target.exists() and source.is_relative_to(target):
        _fail("refusing to build: the source database lives inside the output directory")
    if target.exists():
        if not target.is_dir():
            _fail(f"output path exists and is not a directory: {target}")
        if any(target.iterdir()) and not (target / "manifest.json").is_file():
            _fail(
                "refusing to build into a non-empty directory that is not a "
                "previous segment index (source data protection)"
            )
    parent = target.parent
    parent.mkdir(parents=True, exist_ok=True)

    staging = Path(tempfile.mkdtemp(prefix=f".{target.name}.staging-", dir=parent))
    promoted = False
    try:
        manifest = _build_into_staging(source, staging, segment_docs)
        with SegmentIndex.open_raw(staging, manifest) as probe:
            probe.validate_structure()
        checksums = {
            path.relative_to(staging).as_posix(): _sha256_file(path)
            for path in sorted(staging.rglob("*"))
            if path.is_file()
        }
        manifest["sha256"] = checksums
        _write_and_fsync(
            staging / "manifest.json",
            lambda s: s.write(json.dumps(manifest, indent=2).encode()),
        )
        _fsync_directory(staging)
        if target.exists():
            _promote_replacing(staging, target, parent)
        else:
            try:
                os.rename(staging, target)
            except OSError as exc:
                _fail(f"promotion rename failed, nothing was published: {exc}")
        promoted = True
        return manifest
    finally:
        if not promoted and staging.exists():
            shutil.rmtree(staging, ignore_errors=True)


def _promote_replacing(staging: Path, target: Path, parent: Path) -> None:
    """Replace an existing index with rollback on rename failure."""
    backup = parent / f".{target.name}.backup-{datetime.now(UTC).strftime('%Y%m%dT%H%M%S%f')}"
    os.rename(target, backup)
    try:
        os.rename(staging, target)
    except OSError as exc:
        try:
            os.rename(backup, target)
        except OSError as restore_exc:
            raise RuntimeError(
                f"promotion failed ({exc}) and rollback also failed "
                f"({restore_exc}); the previous index is preserved at {backup}"
            ) from restore_exc
        raise RuntimeError(
            f"promotion rename failed ({exc}); previous index restored"
        ) from exc
    _fsync_directory(parent)
    shutil.rmtree(backup, ignore_errors=True)


def _build_into_staging(
    source: Path, staging: Path, segment_docs: int
) -> dict[str, Any]:
    """Stream documents from SQLite into serialized segments."""
    pmid_batches: list[np.ndarray] = []
    doclens_batches: list[np.ndarray] = []
    segment_entries: list[dict[str, Any]] = []
    ordinal = 0

    build = _SegmentBuild()
    current_doclens: list[int] = []
    current_pmids: list[int] = []

    def flush_segment() -> None:
        nonlocal build, current_doclens, current_pmids, pmid_batches, doclens_batches
        if build.doc_count == 0:
            return
        doclens_array = np.asarray(current_doclens, dtype=np.uint32)
        pmids_array = np.asarray(current_pmids, dtype=np.uint32)
        entry = _serialize_segment(
            build,
            doclens_array,
            pmids_array,
            staging / f"segment-{len(segment_entries):06d}",
        )
        entry["doc_first_ordinal"] = ordinal - build.doc_count
        entry["doc_last_ordinal"] = ordinal - 1
        segment_entries.append(entry)
        pmid_batches.append(pmids_array)
        doclens_batches.append(doclens_array)
        build = _SegmentBuild()
        current_doclens = []
        current_pmids = []

    for pmid, title, abstract, mesh_json, docsize in _iter_documents(source):
        if build.doc_count >= segment_docs:
            flush_segment()
        title_tokens = tokenize(title)
        abstract_tokens = tokenize(abstract)
        mesh_tokens = tokenize(mesh_json)
        if (len(title_tokens), len(abstract_tokens), len(mesh_tokens)) != docsize:
            _fail(
                f"tokenizer divergence for pmid {pmid}: "
                f"built {(len(title_tokens), len(abstract_tokens), len(mesh_tokens))} "
                f"vs FTS5 docsize {docsize}"
            )
        counts: dict[str, int] = {}
        for token in title_tokens:
            counts[token] = counts.get(token, 0) + 1
        for token in abstract_tokens:
            counts[token] = counts.get(token, 0) + 1
        for token in mesh_tokens:
            counts[token] = counts.get(token, 0) + 1
        build.add_document(counts, build.doc_count)
        current_doclens.append(len(title_tokens) + len(abstract_tokens) + len(mesh_tokens))
        current_pmids.append(int(pmid))
        ordinal += 1
    flush_segment()

    if ordinal == 0:
        _fail("source database contains no documents")

    # Memory-batched duplicate-PMID check: per-batch sorted diff plus strictly
    # ascending batch boundaries. Never concatenates all PMIDs for the check.
    carry: int | None = None
    for index, pmids_batch in enumerate(pmid_batches):
        if pmids_batch.size and np.any(np.diff(pmids_batch.astype(np.int64)) <= 0):
            _fail(f"duplicate or unsorted PMID inside batch {index}")
        if carry is not None and pmids_batch.size and int(pmids_batch[0]) <= carry:
            _fail("PMIDs are not strictly ascending across batches")
        if pmids_batch.size:
            carry = int(pmids_batch[-1])

    pmids_all = np.concatenate(pmid_batches)
    doclens_all = np.concatenate(doclens_batches)
    for name, payload in (("pmids.npy", pmids_all), ("doclens.npy", doclens_all)):
        _write_and_fsync(staging / name, lambda stream, array=payload: np.save(stream, array))
    del pmid_batches, doclens_batches, pmids_all, doclens_all

    docs_count = ordinal
    total_tokens = sum(entry["segment_tokens"] for entry in segment_entries)
    manifest = {
        "format": FORMAT,
        "bm25": dict(REFERENCE_BM25),
        "tokenizer": "fts5-unicode61-compatible",
        "fields": list(TOKENIZED_FIELDS),
        "segment_docs": segment_docs,
        "segment_count": len(segment_entries),
        "docs_count": docs_count,
        "total_tokens": total_tokens,
        "avgdl": float(total_tokens) / float(docs_count),
        "source_database": str(source),
        "created_at_utc": datetime.now(UTC).isoformat(),
        "segments": segment_entries,
    }
    return manifest


class QueryStats:
    """Separated counters for one executed query."""

    def __init__(self) -> None:
        self.segments_evaluated = 0
        self.segments_with_results = 0
        self.matched_terms = 0
        self.posting_lists_scanned = 0
        self.candidates = 0

    def as_dict(self) -> dict[str, int]:
        return {
            "segments_evaluated": self.segments_evaluated,
            "segments_with_results": self.segments_with_results,
            "matched_terms": self.matched_terms,
            "posting_lists_scanned": self.posting_lists_scanned,
            "candidates": self.candidates,
        }


class SegmentIndex:
    """Loaded, validated, mmap-backed segment index."""

    def __init__(
        self,
        index_dir: Path,
        manifest: dict[str, Any],
        *,
        verify_checksums: bool,
        validate_structure: bool = True,
    ) -> None:
        self.index_dir = index_dir
        self.manifest = manifest
        self.k1 = float(manifest["bm25"]["k1"])
        self.b = float(manifest["bm25"]["b"])
        self.segments: list[dict[str, Any]] = []
        self._last_stats = QueryStats()
        self._open_all(verify_checksums)
        if validate_structure:
            self.validate_structure()

    # ------------------------------------------------------------------ load

    @classmethod
    def load(cls, index_dir: str | Path, *, verify_checksums: bool = True) -> SegmentIndex:
        directory = Path(index_dir)
        manifest_path = directory / "manifest.json"
        if not manifest_path.is_file():
            _fail(f"not a segment index (missing manifest): {directory}")
        manifest = json.loads(manifest_path.read_text())
        cls._validate_manifest_shape(manifest)
        return cls(directory, manifest, verify_checksums=verify_checksums)

    @classmethod
    def open_raw(
        cls,
        index_dir: str | Path,
        manifest: dict[str, Any],
        *,
        verify_checksums: bool = False,
    ) -> SegmentIndex:
        """Open a staged (manifest-less) index for pre-publication validation."""
        return cls(
            Path(index_dir), manifest, verify_checksums=verify_checksums, validate_structure=True
        )

    def __enter__(self) -> SegmentIndex:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        self.segments = []

    @staticmethod
    def _validate_manifest_shape(manifest: dict[str, Any]) -> None:
        if not isinstance(manifest, dict):
            _fail("manifest must be a JSON object")
        if manifest.get("format") != FORMAT:
            _fail(f"unsupported index format {manifest.get('format')!r}; expected {FORMAT!r}")
        bm25 = manifest.get("bm25")
        if not isinstance(bm25, dict) or set(bm25) != {"k1", "b"}:
            _fail("manifest bm25 settings missing or invalid")
        if bm25 != REFERENCE_BM25:
            _fail(
                f"manifest bm25 {bm25!r} does not match the reference engine "
                f"parameters {REFERENCE_BM25!r}; refusing to load a divergent index"
            )
        if manifest.get("tokenizer") != "fts5-unicode61-compatible":
            _fail("unknown tokenizer record in manifest")
        if manifest.get("fields") != list(TOKENIZED_FIELDS):
            _fail("manifest fields do not match the reference fields")
        segments = manifest.get("segments")
        if not isinstance(segments, list) or not segments:
            _fail("manifest has no segments")
        if manifest.get("segment_count") != len(segments):
            _fail("manifest segment_count does not match the segment list")
        if not isinstance(manifest.get("docs_count"), int) or manifest["docs_count"] < 1:
            _fail("manifest docs_count must be a positive integer")
        if not isinstance(manifest.get("total_tokens"), int) or manifest["total_tokens"] < 1:
            _fail("manifest total_tokens must be a positive integer")
        expected_names = [f"segment-{index:06d}" for index in range(len(segments))]
        if [entry.get("name") for entry in segments] != expected_names:
            _fail("segment names are not the contiguous expected sequence")
        for entry in segments:
            for key in (
                "docs",
                "terms",
                "postings",
                "doc_first_ordinal",
                "doc_last_ordinal",
                "segment_tokens",
            ):
                if not isinstance(entry.get(key), int):
                    _fail(f"segment entry missing integer {key}")

    def _open_all(self, verify_checksums: bool) -> None:
        checksum_files: list[Path] = []
        self.pmids = np.load(self.index_dir / "pmids.npy", mmap_mode="r")
        self.doclens = np.load(self.index_dir / "doclens.npy", mmap_mode="r")
        if self.pmids.dtype != np.uint32 or self.pmids.shape != (self.manifest["docs_count"],):
            _fail("pmids.npy dtype/shape inconsistent with manifest")
        if self.doclens.dtype != np.uint32 or self.doclens.shape != (self.manifest["docs_count"],):
            _fail("doclens.npy dtype/shape inconsistent with manifest")
        checksum_files.append(self.index_dir / "pmids.npy")
        checksum_files.append(self.index_dir / "doclens.npy")
        expected_ordinal = 0
        self.segments = []
        for entry in self.manifest["segments"]:
            segment = self._open_segment(entry, verify_checksums, checksum_files)
            if entry["doc_first_ordinal"] != expected_ordinal:
                _fail(f"segment {entry['name']} ordinals are not contiguous")
            if entry["doc_last_ordinal"] - entry["doc_first_ordinal"] + 1 != entry["docs"]:
                _fail(f"segment {entry['name']} ordinal span does not match docs")
            expected_ordinal = entry["doc_last_ordinal"] + 1
            self.segments.append(segment)
        if expected_ordinal != self.manifest["docs_count"]:
            _fail("segment doc counts do not sum to manifest docs_count")
        self._pmid_str_cache: list[np.ndarray] = [
            np.array([str(int(p)) for p in np.asarray(s["pmids"]).tolist()], dtype="<U10")
            for s in self.segments
        ]
        if verify_checksums:
            recorded = self.manifest.get("sha256")
            if not isinstance(recorded, dict) or not recorded:
                _fail("manifest is missing the sha256 checksum table")
            for path in checksum_files:
                relative = path.relative_to(self.index_dir).as_posix()
                if recorded.get(relative) != _sha256_file(path):
                    _fail(f"checksum mismatch for {relative}")

    def _open_segment(
        self,
        entry: dict[str, Any],
        verify_checksums: bool,
        checksum_files: list[Path],
    ) -> dict[str, Any]:
        directory = self.index_dir / entry["name"]
        if not directory.is_dir():
            _fail(f"segment directory missing: {directory}")
        segment: dict[str, Any] = {"entry": entry, "dir": directory}
        for filename, dtype in _SEGMENT_NPY:
            path = directory / filename
            if not path.is_file():
                _fail(f"segment {entry['name']} is missing {filename}")
            if verify_checksums:
                checksum_files.append(path)
            array = np.load(path, mmap_mode="r")
            if array.dtype != dtype:
                _fail(
                    f"segment {entry['name']} {filename} has dtype {array.dtype}, "
                    f"expected {dtype}"
                )
            segment[filename[:-4]] = array
        blob_path = directory / "terms_blob.bin"
        if not blob_path.is_file():
            _fail(f"segment {entry['name']} is missing terms_blob.bin")
        if verify_checksums:
            checksum_files.append(blob_path)
        terms_bytes = blob_path.read_bytes()
        try:
            terms_blob = terms_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            _fail(f"segment {entry['name']} terms blob is not valid UTF-8: {exc}")
        segment["terms_blob"] = terms_blob
        segment["terms_bytes"] = terms_bytes
        byte_offsets = np.asarray(segment["term_byte_offsets"])
        if byte_offsets.shape != (entry["terms"] + 1,):
            _fail(f"segment {entry['name']} term_byte_offsets length mismatch")
        if entry["terms"] and (
            int(byte_offsets[0]) != 0 or bool(np.any(np.diff(byte_offsets) <= 0))
        ):
            _fail(f"segment {entry['name']} term byte offsets are not strictly monotone")
        if int(byte_offsets[-1]) != len(terms_bytes):
            _fail(f"segment {entry['name']} term byte offsets exceed the blob")
        return segment

    # ------------------------------------------------------------ validation

    def validate_structure(self) -> None:
        """Full structural validation, memory bounded per segment/window."""
        manifest = self.manifest
        total_tokens = int(np.asarray(self.doclens).sum())
        if manifest["total_tokens"] != total_tokens:
            _fail("manifest total_tokens does not equal sum(doclens)")
        expected_avgdl = float(total_tokens) / float(manifest["docs_count"])
        if manifest.get("avgdl") is not None and manifest["avgdl"] != expected_avgdl:
            _fail("manifest avgdl does not equal total_tokens / docs_count")
        for segment in self.segments:
            self._validate_segment(segment)
        # Global PMIDs: strictly ascending overall (batched, no full copy).
        pmids = np.asarray(self.pmids)
        carry: int | None = None
        for start in range(0, pmids.size, PMID_DUP_CHECK_BATCH):
            window = pmids[start : start + PMID_DUP_CHECK_BATCH]
            if np.any(np.diff(window.astype(np.int64)) <= 0):
                _fail(f"duplicate or unsorted PMIDs in window [{start}, {start + window.size})")
            if carry is not None and int(window[0]) <= carry:
                _fail("PMIDs not strictly ascending across validation windows")
            if window.size:
                carry = int(window[-1])

    def _validate_segment(self, segment: dict[str, Any]) -> None:
        entry = segment["entry"]
        name = entry["name"]
        term_offsets = np.asarray(segment["term_offsets"])
        postings = np.asarray(segment["postings_docid"])
        tf = np.asarray(segment["postings_tf"])
        doclens = np.asarray(segment["doclens"])
        pmids = np.asarray(segment["pmids"])
        lens = np.asarray(segment["pmid_lens"])
        n_terms = entry["terms"]
        if term_offsets.shape != (n_terms + 1,):
            _fail(f"segment {name}: term_offsets length mismatch")
        if n_terms and (int(term_offsets[0]) != 0 or bool(np.any(np.diff(term_offsets) < 0))):
            _fail(f"segment {name}: term_offsets are not monotone")
        if int(term_offsets[-1]) != postings.size:
            _fail(f"segment {name}: term_offsets do not cover the postings arrays")
        if entry["postings"] != postings.size:
            _fail(
                f"segment {name}: manifest postings count {entry['postings']} does "
                f"not match the arrays ({postings.size})"
            )
        if postings.size != tf.size:
            _fail(f"segment {name}: postings arrays are not aligned")
        if tf.size and int(tf.min()) < 1:
            _fail(f"segment {name}: zero (or invalid) TF value present")
        if doclens.shape != (entry["docs"],):
            _fail(f"segment {name}: doclens length mismatch")
        if int(doclens.min()) < 1:
            _fail(f"segment {name}: zero-length document present")
        if int(doclens.sum()) != entry["segment_tokens"]:
            _fail(f"segment {name}: doclens do not sum to segment_tokens")
        if pmids.shape != (entry["docs"],):
            _fail(f"segment {name}: pmids length mismatch")
        if lens.shape != (entry["docs"],):
            _fail(f"segment {name}: pmid_lens length mismatch")
        if np.any(np.diff(pmids.astype(np.int64)) <= 0):
            _fail(f"segment {name}: PMIDs not strictly ascending/unique")
        expected_lens = np.asarray([len(str(int(p))) for p in pmids.tolist()], dtype=np.uint8)
        if not np.array_equal(lens, expected_lens):
            _fail(f"segment {name}: pmid_lens do not match the PMIDs")
        # Vocabulary: strictly ascending, hence unique.
        terms = self._segment_terms(segment)
        if len(terms) != n_terms:
            _fail(f"segment {name}: vocabulary size does not match the manifest")
        if any(a >= b for a, b in zip(terms, terms[1:], strict=False)):
            _fail(f"segment {name}: vocabulary is not strictly ascending (duplicate or order)")
        # Per-term posting lists: decoded ids strictly increasing and in range.
        for term_id in range(n_terms):
            start, end = int(term_offsets[term_id]), int(term_offsets[term_id + 1])
            if end == start:
                continue
            decoded = np.cumsum(np.asarray(postings[start:end], dtype=np.int64))
            if np.any(np.diff(decoded) <= 0):
                _fail(f"segment {name}: delta decoding is not strictly increasing")
            if int(decoded[-1]) >= entry["docs"]:
                _fail(f"segment {name}: decoded doc id out of segment range")

    def _segment_term(self, segment: dict[str, Any], term_id: int) -> str:
        offsets = segment["term_byte_offsets"]
        start = int(offsets[term_id])
        end = int(offsets[term_id + 1])
        return segment["terms_bytes"][start:end].decode("utf-8")

    def _segment_terms(self, segment: dict[str, Any]) -> list[str]:
        return [self._segment_term(segment, i) for i in range(segment["entry"]["terms"])]

    # --------------------------------------------------------------- lookup

    def _find_term(self, segment: dict[str, Any], term: str) -> tuple[int, int] | None:
        """Binary search the UTF-8 term blob; return the posting range or None.

        UTF-8 byte order equals code point order, so binary search over the
        blob reproduces the lexicographic term order of the vocabulary.
        """
        offsets = segment["term_byte_offsets"]
        encoded = term.encode("utf-8")
        blob = segment["terms_bytes"]
        low, high = 0, int(offsets.shape[0]) - 1
        while low < high:
            mid = (low + high) // 2
            candidate = blob[int(offsets[mid]) : int(offsets[mid + 1])]
            if candidate < encoded:
                low = mid + 1
            else:
                high = mid
        if low >= int(offsets.shape[0]) - 1:
            return None
        if blob[int(offsets[low]) : int(offsets[low + 1])] != encoded:
            return None
        posting_offsets = segment["term_offsets"]
        return int(posting_offsets[low]), int(posting_offsets[low + 1])

    # ---------------------------------------------------------------- query

    def query_phrases(self, query: str, *, match_mode: str | None = None) -> list[str]:
        """Resolve a user query into the reference engine's phrase list.

        Mirrors :mod:`spark.retrieval` mode resolution and guards: the strict
        builders validate length/token limits and generic-word filtering; the
        resulting tokens are exactly what FTS5 would tokenize out of the
        quoted expression, so the segment engine scores the same phrases.
        Multi-token phrases fail closed (adjacency is not implemented).
        """
        from spark.retrieval import (
            build_fts_query,
            build_fts_query_narrow,
            build_fts_query_relaxed,
        )

        if not query.strip():
            _fail("query must not be empty")
        if match_mode is None:
            match_mode = "or"
        if match_mode not in {"and", "or", "narrow"}:
            _fail("match_mode must be 'and', 'or' or 'narrow'")
        if match_mode == "or":
            build_fts_query_relaxed(query)
        elif match_mode == "narrow":
            build_fts_query_narrow(query)
        else:
            build_fts_query(query)
        tokens = query.split()
        if match_mode == "narrow":
            tokens = [t for t in tokens if _generic_lookup_form(t) not in GENERIC_QUERY_WORDS]
        phrases: list[str] = []
        for raw in tokens:
            sub = tokenize(raw)
            if len(sub) != 1:
                _fail(
                    "multi-token phrase queries are not supported by the segment "
                    "engine (fail closed); use the reference engine for adjacency"
                )
            phrases.append(sub[0])
        if not phrases:
            _fail("query contains only generic words; nothing left to search")
        return phrases

    def _phrase_idfs(self, phrases: list[str]) -> list[float | None]:
        """Per-phrase IDF replicating FTS5, including the 1e-6 clamp."""
        n_rows = float(self.manifest["docs_count"])
        idfs: list[float | None] = []
        for phrase in phrases:
            df = 0
            for segment in self.segments:
                located = self._find_term(segment, phrase)
                if located is not None:
                    df += located[1] - located[0]
            if df == 0:
                idfs.append(None)
            else:
                idf = math.log((n_rows - df + 0.5) / (df + 0.5))
                idfs.append(1e-6 if idf <= 0.0 else idf)
        return idfs

    def _score_segment(
        self,
        segment: dict[str, Any],
        phrases: list[str],
        idfs: list[float | None],
        avgdl: float,
        *,
        stats: QueryStats | None = None,
    ) -> tuple[np.ndarray, np.ndarray]:
        """Accumulate (scores, matched-phrase bitmask) for one segment.

        Per document, contributions are added in query phrase order with the
        same IEEE-754 double operations as SQLite's bm25(), so sums are
        bit-identical. The bitmask marks WHICH phrase indices matched, so the
        AND-mode candidate test stays correct for repeated query tokens.
        """
        entry = segment["entry"]
        scores = np.zeros(entry["docs"], dtype=np.float64)
        matched = np.zeros(entry["docs"], dtype=np.uint64)
        k1, b = self.k1, self.b
        for phrase_index, (phrase, idf) in enumerate(zip(phrases, idfs, strict=False)):
            if idf is None:
                continue
            located = self._find_term(segment, phrase)
            if located is None:
                continue
            start, end = located
            if stats is not None:
                stats.posting_lists_scanned += 1
            deltas = np.asarray(segment["postings_docid"][start:end], dtype=np.uint32)
            tfs = np.asarray(segment["postings_tf"][start:end], dtype=np.float64)
            local_docs = np.cumsum(deltas.astype(np.int64))
            doclens_here = np.asarray(segment["doclens"])[local_docs].astype(np.float64)
            scores[local_docs] += idf * (
                (tfs * (k1 + 1.0)) / (tfs + k1 * (1.0 - b + b * doclens_here / avgdl))
            )
            matched[local_docs] |= np.uint64(1 << phrase_index)
        return scores, matched

    @staticmethod
    def _all_phrases_mask(n_phrases: int) -> np.uint64:
        if n_phrases < 1 or n_phrases > 64:
            _fail("query phrase count out of the bitmask range (1..64)")
        return np.uint64((1 << n_phrases) - 1) if n_phrases < 64 else np.uint64(2**64 - 1)

    def search(
        self,
        query: str,
        limit: int = 100,
        *,
        match_mode: str | None = None,
    ) -> list[dict[str, Any]]:
        """Top-K search replicating ``ORDER BY bm25(docs_fts), d.pmid``."""
        from spark.config import load_settings

        settings = load_settings()
        if not 1 <= limit <= settings.max_search_limit:
            _fail(f"limit must be between 1 and {settings.max_search_limit}")
        phrases = self.query_phrases(query, match_mode=match_mode)
        idfs = self._phrase_idfs(phrases)
        stats = QueryStats()
        self._last_stats = stats
        stats.matched_terms = len(
            {p for p, idf in zip(phrases, idfs, strict=False) if idf is not None}
        )
        avgdl = float(self.manifest["total_tokens"]) / float(self.manifest["docs_count"])
        mode_and = match_mode == "and"
        n_phrases = len(phrases)
        all_mask = self._all_phrases_mask(n_phrases)
        collected: list[tuple[float, int]] = []  # (internal score, pmid int)

        for segment_index, segment in enumerate(self.segments):
            stats.segments_evaluated += 1
            scores, matched = self._score_segment(segment, phrases, idfs, avgdl, stats=stats)
            if mode_and:
                candidate_ids = np.flatnonzero(matched == all_mask)
            else:
                candidate_ids = np.flatnonzero(scores > 0.0)
            if candidate_ids.size == 0:
                continue
            stats.segments_with_results += 1
            stats.candidates += int(candidate_ids.size)
            seg_scores = scores[candidate_ids]
            pmids_seg = np.asarray(segment["pmids"])
            pmid_strs = self._pmid_str_cache[segment_index]
            if candidate_ids.size <= limit:
                for local, score in zip(candidate_ids.tolist(), seg_scores.tolist(), strict=False):
                    collected.append((float(score), int(pmids_seg[local])))
            else:
                # Top-K inside the segment with the exact global ordering key:
                # (-score ascending, pmid TEXT ascending). numpy string order
                # equals SQLite BINARY collation for the digit-only PMID text.
                keys = np.lexsort((pmid_strs[candidate_ids], -seg_scores))
                for position in keys[:limit].tolist():
                    local = int(candidate_ids[position])
                    collected.append((float(seg_scores[position]), int(pmids_seg[local])))

        collected.sort(key=lambda item: (-item[0], str(item[1])))
        results: list[dict[str, Any]] = []
        for rank, (score, pmid) in enumerate(collected[:limit], start=1):
            results.append({"pmid": str(pmid), "score": -1.0 * score, "rank": rank})
        return results

    # ----------------------------------------------------------- exact rank

    def score_candidates(
        self,
        query: str,
        candidate_pmids: list[int],
        *,
        match_mode: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Score a fixed candidate set (hybrid architecture path).

        The SQLite side stays responsible for candidate generation and the
        bibliographic filters it already owns (year/language/journal/pub_type);
        this method re-scores the surviving PMIDs with the exact reference BM25
        so the hybrid path ranks identically to both pure engines. Candidates
        absent from the index are ignored; ordering, tie-breaking and the
        returned score convention match :meth:`search`.
        """
        phrases = self.query_phrases(query, match_mode=match_mode)
        idfs = self._phrase_idfs(phrases)
        avgdl = float(self.manifest["total_tokens"]) / float(self.manifest["docs_count"])
        all_mask = self._all_phrases_mask(len(phrases))
        mode_and = match_mode == "and"
        wanted = np.asarray(sorted({int(p) for p in candidate_pmids}), dtype=np.uint32)
        collected: list[tuple[float, int]] = []
        for segment in self.segments:
            pmids_seg = np.asarray(segment["pmids"])
            positions = np.searchsorted(pmids_seg, wanted)
            inside = positions < pmids_seg.size
            if not bool(inside.any()):
                continue
            positions = positions[inside]
            local_docs = positions[pmids_seg[positions] == wanted[inside]]
            if local_docs.size == 0:
                continue
            scores, matched = self._score_segment(segment, phrases, idfs, avgdl)
            if mode_and:
                local_docs = local_docs[matched[local_docs] == all_mask]
                if local_docs.size == 0:
                    continue
            for local, score in zip(
                local_docs.tolist(), scores[local_docs].tolist(), strict=False
            ):
                collected.append((float(score), int(pmids_seg[local])))
        collected.sort(key=lambda item: (-item[0], str(item[1])))
        results: list[dict[str, Any]] = []
        for rank, (score, pmid) in enumerate(collected[:limit], start=1):
            results.append({"pmid": str(pmid), "score": -1.0 * score, "rank": rank})
        return results

    def exact_rank_full(self, query: str, pmid: str, *, match_mode: str | None = None) -> int:
        """Exact rank of ``pmid`` computed by fully enumerating the ranking.

        Auditable and simple: score every matched document, order with the
        exact global key (-score, pmid text), and report the 1-based position.
        Intended for verification, not for hot paths.
        """
        results = self._search_all(query, match_mode=match_mode)
        target = int(pmid)
        for position, (candidate_pmid, _score) in enumerate(results, start=1):
            if candidate_pmid == target:
                return position
        _fail(f"pmid {pmid} is not a result for this query")

    def _search_all(
        self, query: str, *, match_mode: str | None = None
    ) -> list[tuple[int, float]]:
        """Full enumeration (no LIMIT) as (pmid, internal score) in exact order."""
        phrases = self.query_phrases(query, match_mode=match_mode)
        idfs = self._phrase_idfs(phrases)
        avgdl = float(self.manifest["total_tokens"]) / float(self.manifest["docs_count"])
        mode_and = match_mode == "and"
        all_mask = self._all_phrases_mask(len(phrases))
        collected: list[tuple[int, float]] = []
        for segment in self.segments:
            scores, matched = self._score_segment(segment, phrases, idfs, avgdl)
            candidate_ids = (
                np.flatnonzero(matched == all_mask) if mode_and else np.flatnonzero(scores > 0.0)
            )
            pmids_seg = np.asarray(segment["pmids"])
            for local, score in zip(
                candidate_ids.tolist(), scores[candidate_ids].tolist(), strict=False
            ):
                collected.append((int(pmids_seg[local]), float(score)))
        collected.sort(key=lambda item: (-item[1], str(item[0])))
        return collected

    @property
    def last_stats(self) -> QueryStats:
        return self._last_stats

    # ----------------------------------------------------------- diagnostic

    def index_bytes(self) -> int:
        """Total on-disk size of the index tree in bytes."""
        return sum(path.stat().st_size for path in self.index_dir.rglob("*") if path.is_file())


# ---------------------------------------------------------------- QID helpers


def qids_to_map(rows: list[dict[str, Any]], *, key: str = "query_id") -> dict[str, dict[str, Any]]:
    """Convert query rows into a map, rejecting duplicate QIDs BEFORE dict conversion."""
    mapping: dict[str, dict[str, Any]] = {}
    for row in rows:
        qid = str(row.get(key, "")).strip()
        if not qid:
            _fail("query row without a usable query_id")
        if qid in mapping:
            _fail(f"duplicate query_id in baseline rows: {qid}")
        mapping[qid] = row
    return mapping


def check_qids_match(qids: list[str], baseline_keys: list[str]) -> None:
    """Bidirectional QID/baseline key equality, failing closed with details."""
    qid_set, key_set = set(qids), set(baseline_keys)
    if len(qid_set) != len(qids):
        _fail("duplicate QIDs in the query list")
    if len(key_set) != len(baseline_keys):
        _fail("duplicate keys in the baseline map")
    missing = sorted(qid_set - key_set)
    extra = sorted(key_set - qid_set)
    if missing or extra:
        _fail(f"QIDs and baseline keys diverge; missing={missing[:10]} extra={extra[:10]}")

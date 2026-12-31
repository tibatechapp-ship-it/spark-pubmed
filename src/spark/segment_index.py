"""Grouped mmap segment index with exact SQLite FTS5 BM25 parity.

Alternative lexical retrieval core for SPARK.  Builds a read-only,
memory-mapped, segment-grouped inverted index from an existing SPARK
SQLite/FTS5 database and reproduces ``spark.retrieval.search`` ranking
exactly: same unicode61 tokenization, same phrase semantics, same BM25
arithmetic (k1=1.2, b=0.75, unit column weights, IDF floor 1e-6, negative
scores) and the same tie-break (``pmid`` TEXT ascending).

Guarantees
----------
* Standard library only.  ``.npy`` files use a strict codec (no pickle,
  whitelisted dtypes) mapped via ``mmap`` + ``memoryview``.
* Tokenization is never reimplemented: a SQLite FTS5 ``fts5vocab(instance)``
  oracle yields the exact token stream.  A tokenizer fingerprint in the
  manifest is re-verified at load time, so an index built under a different
  SQLite unicode61 behaviour fails closed.
* Build safety: source opened read-only; input/output paths must not
  overlap; staging build on the destination filesystem; deep validation
  before ``manifest.json`` is written last; atomic directory promotion with
  backup/restore preserves the previous index on any failure.
* Validation tiers: the loader always checks manifest consistency, file
  hashes, NPY headers/shapes/sizes and single-array invariants; ``deep=True``
  (build time, ``validate_index``) adds cross-array checks (DF vs postings,
  per-doc TF sums vs lengths, position ordering/ranges).

Known limitations (documented, not hidden)
-----------------------------------------
* Ranking core only: no MeSH expansion, meta filters or Arabic path; those
  stay on SQLite/FTS5 (hybrid routing).  Results carry ``pmid``/``score``;
  full fields are fetched from ``docs`` by the caller.
* Multi-token query phrases (``PD-1`` -> phrase ``pd 1``) use positional
  postings; their DF is computed by scanning constituent postings at query
  time.
* Build tokenization costs one FTS5 insert per source row; load validation
  is O(index size) Python scanning.  Correctness-first trade-offs.
* Little-endian hosts only (zero-copy mmap).  Single-threaded query use.
"""
from __future__ import annotations

import array
import ast
import bisect
import hashlib
import heapq
import json
import math
import mmap
import os
import shutil
import sqlite3
import struct
import sys
import tempfile
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

try:
    import fcntl
except ImportError:  # Windows
    fcntl = None  # type: ignore[assignment]

from spark.config import load_settings
from spark.ingest import fts_rowid
from spark.provenance import read_only_uri
from spark.retrieval import (
    GENERIC_QUERY_WORDS,
    MAX_QUERY_CHARS,
    MAX_QUERY_TOKENS,
    _generic_lookup_form,
)

FORMAT_KIND = "spark.segment-index/v1"
FORMAT_VERSION = 1
BM25_K1 = 1.2
BM25_B = 0.75
BM25_COLUMN_WEIGHTS = (1.0, 1.0, 1.0)
IDF_FLOOR = 1e-6
COLUMN_STRIDE = 1 << 24
INDEXED_COLUMNS = ("title", "abstract", "mesh")
DEFAULT_SEGMENT_SIZE = 4096
MAX_TERM_FREQ = 0xFFFF
UINT32_MAX = 0xFFFFFFFF
_PMID_BATCH = 1024
_VOCAB_BATCH = 4096


class SegmentIndexError(ValueError):
    """Base error for segment index failures (fails closed)."""


class BuildError(SegmentIndexError):
    """Index construction or promotion failed; previous index is preserved."""


class CorruptIndexError(SegmentIndexError):
    """An index file violates its declared format or invariants."""


class IncompatibleIndexError(SegmentIndexError):
    """Index format, BM25 configuration or tokenizer differs from this build."""


class CorpusIdentityMismatchError(SegmentIndexError):
    """The index was built over different corpus bytes than the binding database.

    Raised when a caller pins an index to a database via
    ``expect_corpus_sha256`` and the manifest cannot prove the same corpus:
    either the recorded identity differs, or the manifest predates the
    binding field and cannot prove anything at all.  Both cases fail closed;
    an index that cannot prove it matches the database is never queried
    against it (2026-12-30 review, P0-1).
    """


# --------------------------------------------------------------------------
# Strict NPY codec (stdlib only; no pickle, whitelisted dtypes, exact sizes)
# --------------------------------------------------------------------------
_NPY_MAGIC = b"\x93NUMPY"
_DTYPES = {"u1": ("|u1", "B", 1), "u2": ("<u2", "H", 2),
           "u4": ("<u4", "I", 4), "u8": ("<u8", "Q", 8)}


def _npy_preamble(dtype: str, length: int) -> bytes:
    descr = _DTYPES[dtype][0]
    header = f"{{'descr': '{descr}', 'fortran_order': False, 'shape': ({length},), }}"
    base = len(_NPY_MAGIC) + 2 + 2 + len(header) + 1
    pad = (64 - base % 64) % 64
    header = header + " " * pad + "\n"
    return (_NPY_MAGIC + b"\x01\x00" + struct.pack("<H", len(header))
            + header.encode("latin1"))


def _corpus_identity_stream(connection: sqlite3.Connection) -> str:
    """SHA-256 of the ordered ``(pmid, content_sha256)`` stream of ``docs``.

    This is the shared corpus-binding format: :func:`spark.hybrid.lexical_corpus_identity`
    computes the identical stream at query time, so a manifest recorded by
    this builder can be pinned against a live database.  A drift-pinning test
    asserts the two implementations stay byte-identical.
    """
    digest = hashlib.sha256()
    rows = connection.execute("SELECT pmid, content_sha256 FROM docs ORDER BY pmid")
    for pmid, content_sha256 in rows:
        if content_sha256 is None:
            raise BuildError(
                "record has no content_sha256; cannot compute the corpus identity"
            )
        digest.update(f"{pmid}\t{content_sha256}\n".encode())
    return digest.hexdigest()


def _hash_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_npy(path: Path, values: array.array, dtype: str) -> dict[str, object]:
    """Write one 1-D little-endian NPY file from an ``array.array``."""
    _, code, itemsize = _DTYPES[dtype]
    if values.typecode != code or values.itemsize != itemsize:
        raise BuildError(f"{path.name}: array typecode {values.typecode!r} != {code!r}")
    data = values
    if sys.byteorder != "little" and itemsize > 1:
        data = array.array(code, values)
        data.byteswap()
    with open(path, "wb") as handle:
        handle.write(_npy_preamble(dtype, len(data)))
        handle.write(data.tobytes())
        handle.flush()
        os.fsync(handle.fileno())
    return {"sha256": _hash_file(path), "bytes": path.stat().st_size,
            "dtype": dtype, "length": len(data)}


def write_npy_streamed(path: Path, dtype: str, length: int,
                       chunks: Iterator[array.array]) -> dict[str, object]:
    """Write one 1-D NPY file from bounded chunks; total must equal ``length``."""
    _, code, itemsize = _DTYPES[dtype]
    written = 0
    with open(path, "wb") as handle:
        handle.write(_npy_preamble(dtype, length))
        for chunk in chunks:
            if chunk.typecode != code or chunk.itemsize != itemsize:
                raise BuildError(f"{path.name}: chunk typecode mismatch")
            data = chunk
            if sys.byteorder != "little" and itemsize > 1:
                data = array.array(code, chunk)
                data.byteswap()
            handle.write(data.tobytes())
            written += len(data)
        if written != length:
            raise BuildError(f"{path.name}: streamed {written} != declared {length}")
        handle.flush()
        os.fsync(handle.fileno())
    return {"sha256": _hash_file(path), "bytes": path.stat().st_size,
            "dtype": dtype, "length": length}


def read_npy_header(path: Path) -> tuple[str, int, int]:
    """Parse and strictly validate a v1.0 NPY header; return (descr, n, offset)."""
    with open(path, "rb") as handle:
        if handle.read(6) != _NPY_MAGIC:
            raise CorruptIndexError(f"{path.name}: bad NPY magic")
        version = handle.read(2)
        if version != b"\x01\x00":
            raise CorruptIndexError(f"{path.name}: unsupported NPY version {version!r}")
        raw_len = handle.read(2)
        if len(raw_len) != 2:
            raise CorruptIndexError(f"{path.name}: truncated NPY header length")
        (header_len,) = struct.unpack("<H", raw_len)
        raw = handle.read(header_len)
        if len(raw) != header_len:
            raise CorruptIndexError(f"{path.name}: truncated NPY header")
    try:
        header = ast.literal_eval(raw.decode("latin1").strip())
    except (ValueError, SyntaxError) as exc:
        raise CorruptIndexError(f"{path.name}: unparseable NPY header") from exc
    if not isinstance(header, dict) or set(header) != {"descr", "fortran_order", "shape"}:
        raise CorruptIndexError(f"{path.name}: unexpected NPY header keys")
    if header["fortran_order"] is not False:
        raise CorruptIndexError(f"{path.name}: fortran_order must be False")
    shape = header["shape"]
    if (not isinstance(shape, tuple) or len(shape) != 1
            or not isinstance(shape[0], int) or isinstance(shape[0], bool)
            or shape[0] < 0):
        raise CorruptIndexError(f"{path.name}: unsupported NPY shape {shape!r}")
    if not isinstance(header["descr"], str):
        raise CorruptIndexError(f"{path.name}: non-string dtype")
    return header["descr"], shape[0], 10 + header_len


def open_npy(path: Path, dtype: str, length: int,
             expected_sha256: str | None = None) -> memoryview:
    """Validate then zero-copy map one NPY file as a typed memoryview."""
    descr, code, itemsize = _DTYPES[dtype]
    if sys.byteorder != "little":
        raise IncompatibleIndexError("segment index requires a little-endian host")
    if not path.is_file():
        raise CorruptIndexError(f"missing index file: {path.name}")
    actual_descr, actual_len, offset = read_npy_header(path)
    if actual_descr != descr:
        raise CorruptIndexError(f"{path.name}: dtype {actual_descr!r} != {descr!r}")
    if actual_len != length:
        raise CorruptIndexError(f"{path.name}: length {actual_len} != expected {length}")
    size = path.stat().st_size
    if size != offset + length * itemsize:
        raise CorruptIndexError(f"{path.name}: file size {size} != header+data")
    if expected_sha256 is not None and _hash_file(path) != expected_sha256:
        raise CorruptIndexError(f"{path.name}: SHA-256 mismatch")
    if length == 0:
        return memoryview(b"").cast(code)
    with open(path, "rb") as handle:
        mapping = mmap.mmap(handle.fileno(), 0, access=mmap.ACCESS_READ)
    return memoryview(mapping)[offset:].cast(code)


# --------------------------------------------------------------------------
# Tokenizer oracle: the local SQLite unicode61 tokenizer IS the definition
# --------------------------------------------------------------------------
TOKENIZER_PROBES = (
    "Hello, WORLD! cafe\u0301 naïve résumé ǖǘ ǕǗ Αλφα TNF-α NF-κB PD-1 IL6 β-catenin "
    "e\u0301 combining ①②③ 中文 한국어 ʼn private\ue000use 123 007 x'y z-w "
    "ß Œ œ ﬁ Å å Ø ø Đ đ Ł ł ẞ Σ σ ς Cyrillic АБВ абв Ёё Іі",
)


class Unicode61Oracle:
    """Exact unicode61 tokenization via an in-memory FTS5 instance vocab."""

    def __init__(self) -> None:
        self._con = sqlite3.connect(":memory:")
        self._con.execute("CREATE VIRTUAL TABLE t USING fts5(x)")
        self._con.execute("CREATE VIRTUAL TABLE v USING fts5vocab(t, instance)")
        self._con.execute("CREATE VIRTUAL TABLE d USING fts5(title, abstract, mesh)")
        self._con.execute("CREATE VIRTUAL TABLE dv USING fts5vocab(d, instance)")

    def tokenize(self, text: str) -> list[str]:
        self._con.execute("DELETE FROM t")
        self._con.execute("INSERT INTO t(rowid, x) VALUES(1, ?)", (text,))
        return [row[0] for row in
                self._con.execute("SELECT term FROM v WHERE doc=1 ORDER BY offset")]

    def tokenize_columns(self, title: str, abstract: str, mesh: str) -> dict[str, list[str]]:
        self._con.execute("DELETE FROM d")
        self._con.execute("INSERT INTO d(rowid, title, abstract, mesh) VALUES(1, ?, ?, ?)",
                          (title, abstract, mesh))
        columns: dict[str, list[str]] = {name: [] for name in INDEXED_COLUMNS}
        rows = self._con.execute(
            "SELECT term, col, offset FROM dv WHERE doc=1 ORDER BY col, offset").fetchall()
        for term, col, _offset in rows:
            columns[col].append(term)
        return columns

    def close(self) -> None:
        self._con.close()


def tokenizer_fingerprint(oracle: Unicode61Oracle) -> dict[str, object]:
    probes = {probe: oracle.tokenize(probe) for probe in TOKENIZER_PROBES}
    payload = json.dumps({"sqlite_version": sqlite3.sqlite_version, "probes": probes},
                         sort_keys=True, ensure_ascii=True)
    return {"name": "sqlite-unicode61-oracle", "sqlite_version": sqlite3.sqlite_version,
            "fingerprint_sha256": hashlib.sha256(payload.encode("utf-8")).hexdigest()}


# --------------------------------------------------------------------------
# Build
# --------------------------------------------------------------------------
def _check_paths(database: Path, out_dir: Path) -> None:
    if not database.is_file():
        raise BuildError(f"source database not found: {database}")
    if out_dir == database or database.is_relative_to(out_dir):
        raise BuildError("output directory overlaps the source database path")
    if out_dir.is_relative_to(database):
        raise BuildError("output directory is inside the source database path")
    if out_dir.exists() and not out_dir.is_dir():
        raise BuildError(f"output path exists and is not a directory: {out_dir}")
    if out_dir.is_dir() and any(out_dir.iterdir()):
        manifest = out_dir / "manifest.json"
        try:
            kind = json.loads(manifest.read_text(encoding="utf-8")).get("kind")
        except (OSError, ValueError) as exc:
            raise BuildError(f"refusing to overwrite non-index directory: {out_dir}") from exc
        if kind != FORMAT_KIND:
            raise BuildError(f"refusing to overwrite foreign index directory: {out_dir}")


def _fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def _build_lock(out_dir: Path) -> Iterator[None]:
    """Serialize concurrent segment-index builds targeting ``out_dir``."""
    if fcntl is None:
        yield
        return
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    lock_path = out_dir.with_name(f".{out_dir.name}.build.lock")
    with lock_path.open("a+") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def _promote(staging: Path, out_dir: Path) -> None:
    """Atomically promote staging; restore the previous index on any failure."""
    backup: Path | None = None
    if out_dir.exists():
        backup = Path(tempfile.mkdtemp(prefix=".spark-backup-", dir=out_dir.parent))
        backup.rmdir()
        try:
            os.replace(out_dir, backup)
        except OSError as exc:
            shutil.rmtree(staging, ignore_errors=True)
            raise BuildError(f"cannot move previous index aside: {exc}") from exc
    try:
        os.replace(staging, out_dir)
    except OSError as exc:
        if backup is not None:
            os.replace(backup, out_dir)
        shutil.rmtree(staging, ignore_errors=True)
        raise BuildError(f"promotion failed; previous index restored: {exc}") from exc
    if backup is not None:
        shutil.rmtree(backup, ignore_errors=True)
    _fsync_dir(out_dir.parent)


class _SegmentAccumulator:
    """In-RAM buffers for exactly one segment (bounded by segment_size)."""

    def __init__(self) -> None:
        self.pmids: list[int] = []
        self.lengths: list[int] = []
        self.postings: dict[str, list[tuple[int, int, list[int]]]] = {}

    def add(self, pmid: int, columns: dict[str, list[str]]) -> int:
        local = len(self.pmids)
        tf: dict[str, int] = {}
        positions: dict[str, list[int]] = {}
        for col_index, name in enumerate(INDEXED_COLUMNS):
            tokens = columns[name]
            if len(tokens) >= COLUMN_STRIDE:
                raise BuildError(f"PMID {pmid}: column {name} exceeds COLUMN_STRIDE")
            for offset, term in enumerate(tokens):
                tf[term] = tf.get(term, 0) + 1
                positions.setdefault(term, []).append(col_index * COLUMN_STRIDE + offset)
        length = sum(tf.values())
        if length > UINT32_MAX:
            raise BuildError(f"PMID {pmid}: document length exceeds uint32")
        for term, freq in tf.items():
            if freq > MAX_TERM_FREQ:
                raise BuildError(f"PMID {pmid}: term {term!r} frequency exceeds uint16")
            self.postings.setdefault(term, []).append((local, freq, positions[term]))
        self.pmids.append(pmid)
        self.lengths.append(length)
        return length

    def flush(self, seg_dir: Path) -> tuple[dict[str, object], dict[str, int]]:
        seg_dir.mkdir(parents=True, exist_ok=True)
        terms = sorted(self.postings)
        vocab_blob = bytearray()
        vocab_offsets = array.array("Q", [0])
        term_offsets = array.array("Q", [0])
        deltas = array.array("I")
        tfs = array.array("H")
        pos_offsets = array.array("Q", [0])
        positions = array.array("I")
        df_delta: dict[str, int] = {}
        for term in terms:
            vocab_blob.extend(term.encode("utf-8"))
            vocab_offsets.append(len(vocab_blob))
            plist = self.postings[term]
            df_delta[term] = len(plist)
            previous = -1
            for local, freq, pos in plist:
                delta = local - previous
                if delta < 1:
                    raise BuildError("internal: non-increasing doc ids in postings")
                deltas.append(delta)
                tfs.append(freq)
                positions.extend(pos)
                pos_offsets.append(len(positions))
                previous = local
            term_offsets.append(len(deltas))
        files = {
            "vocab_bytes.npy": write_npy(seg_dir / "vocab_bytes.npy",
                                         array.array("B", vocab_blob), "u1"),
            "vocab_offsets.npy": write_npy(seg_dir / "vocab_offsets.npy", vocab_offsets, "u8"),
            "term_offsets.npy": write_npy(seg_dir / "term_offsets.npy", term_offsets, "u8"),
            "post_deltas.npy": write_npy(seg_dir / "post_deltas.npy", deltas, "u4"),
            "post_tf.npy": write_npy(seg_dir / "post_tf.npy", tfs, "u2"),
            "post_pos_offsets.npy": write_npy(seg_dir / "post_pos_offsets.npy",
                                              pos_offsets, "u8"),
            "positions.npy": write_npy(seg_dir / "positions.npy", positions, "u4"),
            "doc_lengths.npy": write_npy(seg_dir / "doc_lengths.npy",
                                         array.array("I", self.lengths), "u4"),
        }
        meta = {"name": seg_dir.name, "n_docs": len(self.pmids), "n_terms": len(terms),
                "nnz": len(deltas), "n_positions": len(positions),
                "vocab_bytes_len": len(vocab_blob), "files": files}
        return meta, df_delta


def build_segment_index(database: str | Path, out_dir: str | Path, *,
                        segment_size: int = DEFAULT_SEGMENT_SIZE,
                        progress=None) -> dict[str, object]:
    """Build a validated segment index from a SPARK SQLite/FTS5 database.

    The source database is never modified.  The previous index at ``out_dir``
    is preserved unless the new build passes every check and promotes
    atomically.  Returns the promoted manifest.
    """
    database = Path(database).resolve()
    out_dir = Path(out_dir).resolve()
    if not isinstance(segment_size, int) or isinstance(segment_size, bool) or segment_size < 1:
        raise BuildError("segment_size must be a positive integer")
    with _build_lock(out_dir):
        return _build_segment_index_locked(
            database, out_dir, segment_size=segment_size, progress=progress
        )


def _build_segment_index_locked(database: Path, out_dir: Path, *,
                                segment_size: int,
                                progress=None) -> dict[str, object]:
    _check_paths(database, out_dir)
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".spark-staging-", dir=out_dir.parent))
    scratch_path: Path | None = None
    meta_db: sqlite3.Connection | None = None
    oracle = Unicode61Oracle()
    source = sqlite3.connect(read_only_uri(database), uri=True)
    try:
        tables = {row[0] for row in source.execute(
            "SELECT name FROM sqlite_master WHERE type IN ('table','view')")}
        if "docs" not in tables or "docs_fts" not in tables:
            raise BuildError("source database lacks docs/docs_fts; run 'spark ingest' first")
        n_docs = source.execute("SELECT count(*) FROM docs").fetchone()[0]
        n_fts = source.execute("SELECT count(*) FROM docs_fts").fetchone()[0]
        if n_docs != n_fts:
            raise BuildError(f"docs ({n_docs}) and docs_fts ({n_fts}) row counts differ")
        if n_fts == 0:
            raise BuildError("source corpus is empty")
        try:
            corpus_identity = _corpus_identity_stream(source)
        except sqlite3.OperationalError as exc:
            raise BuildError(
                "source database lacks content_sha256; cannot record the corpus "
                "identity that binds this index to its source (fail closed)"
            ) from exc
        deletion_ledger_count = 0
        if "deletion_ledger" in tables:
            deletion_ledger_count = int(
                source.execute("SELECT count(*) FROM deletion_ledger").fetchone()[0]
            )
            leaked = source.execute(
                "SELECT d.pmid FROM docs d "
                "JOIN deletion_ledger l ON l.pmid = d.pmid LIMIT 1"
            ).fetchone()
            if leaked is not None:
                raise BuildError(
                    f"source docs still contains deleted PMID {leaked[0]} from deletion_ledger"
                )
        scratch = tempfile.NamedTemporaryFile(prefix="spark-build-", suffix=".sqlite",
                                              delete=False)
        scratch.close()
        scratch_path = Path(scratch.name)
        meta_db = sqlite3.connect(scratch_path)
        meta_db.execute("PRAGMA temp_store=FILE")
        meta_db.execute("PRAGMA cache_size=-8192")
        meta_db.execute("CREATE TABLE docs_seen(pmid INTEGER PRIMARY KEY, length INTEGER)")
        meta_db.execute("CREATE TABLE vocab(term TEXT PRIMARY KEY, df INTEGER NOT NULL)")
        content = hashlib.sha256()
        segments: list[dict[str, object]] = []
        acc = _SegmentAccumulator()
        total_tokens = 0
        nnz_total = 0
        pos_total = 0
        pending: list[tuple[int, int]] = []
        docs_cursor = source.execute("SELECT pmid FROM docs ORDER BY CAST(pmid AS INTEGER)")
        fts_cursor = source.execute(
            "SELECT rowid, pmid, title, abstract, mesh FROM docs_fts ORDER BY rowid")

        def flush_segment() -> None:
            nonlocal acc, nnz_total, pos_total
            if not acc.pmids:
                return
            seg_dir = staging / "segments" / f"seg-{len(segments):05d}"
            meta, df_delta = acc.flush(seg_dir)
            segments.append(meta)
            nnz_total += meta["nnz"]
            pos_total += meta["n_positions"]
            meta_db.executemany(
                "INSERT INTO vocab(term, df) VALUES(?, ?) "
                "ON CONFLICT(term) DO UPDATE SET df = df + excluded.df",
                sorted(df_delta.items()))
            meta_db.commit()
            acc = _SegmentAccumulator()

        for rowid, pmid, title, abstract, mesh in fts_cursor:
            canonical = fts_rowid(pmid)
            if canonical != rowid:
                raise BuildError(f"docs_fts rowid {rowid} != canonical PMID {pmid!r}")
            doc_row = docs_cursor.fetchone()
            if doc_row is None or doc_row[0] != pmid:
                raise BuildError("docs and docs_fts PMID sets differ")
            content.update(struct.pack("<Q", canonical))
            for field_text in (title, abstract, mesh):
                encoded = field_text.encode("utf-8")
                content.update(struct.pack("<I", len(encoded)))
                content.update(encoded)
            length = acc.add(canonical, oracle.tokenize_columns(title, abstract, mesh))
            total_tokens += length
            pending.append((canonical, length))
            if len(pending) >= _PMID_BATCH:
                try:
                    meta_db.executemany("INSERT INTO docs_seen VALUES(?, ?)", pending)
                except sqlite3.IntegrityError as exc:
                    raise BuildError(f"duplicate PMID across corpus: {exc}") from exc
                meta_db.commit()
                pending = []
            if len(acc.pmids) >= segment_size:
                flush_segment()
                if progress is not None:
                    progress(f"segment {len(segments)} built")
        if docs_cursor.fetchone() is not None:
            raise BuildError("docs and docs_fts PMID sets differ")
        flush_segment()
        if pending:
            try:
                meta_db.executemany("INSERT INTO docs_seen VALUES(?, ?)", pending)
            except sqlite3.IntegrityError as exc:
                raise BuildError(f"duplicate PMID across corpus: {exc}") from exc
            meta_db.commit()
            pending = []
        n_terms = meta_db.execute("SELECT count(*) FROM vocab").fetchone()[0]
        vocab_bytes_len = meta_db.execute(
            "SELECT COALESCE(SUM(LENGTH(CAST(term AS BLOB))), 0) FROM vocab").fetchone()[0]

        def term_chunks(kind: str):
            last = ""
            while True:
                rows = meta_db.execute(
                    "SELECT term, df FROM vocab WHERE term > ? "
                    f"ORDER BY term LIMIT {_VOCAB_BATCH}", (last,)).fetchall()
                if not rows:
                    return
                last = rows[-1][0]
                if kind == "blob":
                    blob = bytearray()
                    for term, _df in rows:
                        blob.extend(term.encode("utf-8"))
                    yield array.array("B", blob)
                else:
                    yield array.array("I", [df for _term, df in rows])

        offsets = array.array("Q", [0])
        running = 0
        last = ""
        while True:
            rows = meta_db.execute(
                f"SELECT term FROM vocab WHERE term > ? ORDER BY term LIMIT {_VOCAB_BATCH}",
                (last,)).fetchall()
            if not rows:
                break
            last = rows[-1][0]
            for (term,) in rows:
                running += len(term.encode("utf-8"))
                offsets.append(running)
        if running != vocab_bytes_len:
            raise BuildError("internal: vocab byte length mismatch")

        def doc_chunks(kind: str):
            last = -1
            while True:
                rows = meta_db.execute(
                    "SELECT pmid, length FROM docs_seen WHERE pmid > ? "
                    f"ORDER BY pmid LIMIT {_VOCAB_BATCH}", (last,)).fetchall()
                if not rows:
                    return
                last = rows[-1][0]
                if kind == "pmid":
                    yield array.array("Q", [pmid for pmid, _length in rows])
                else:
                    yield array.array("I", [length for _pmid, length in rows])

        files: dict[str, object] = {}
        files["vocab_bytes.npy"] = write_npy_streamed(
            staging / "vocab_bytes.npy", "u1", vocab_bytes_len, term_chunks("blob"))
        files["vocab_offsets.npy"] = write_npy(staging / "vocab_offsets.npy", offsets, "u8")
        files["df.npy"] = write_npy_streamed(
            staging / "df.npy", "u4", n_terms, term_chunks("df"))
        files["pmids.npy"] = write_npy_streamed(
            staging / "pmids.npy", "u8", n_fts, doc_chunks("pmid"))
        files["doc_lengths.npy"] = write_npy_streamed(
            staging / "doc_lengths.npy", "u4", n_fts, doc_chunks("length"))
        avgdl = float(total_tokens) / float(n_fts)
        manifest: dict[str, object] = {
            "kind": FORMAT_KIND,
            "format_version": FORMAT_VERSION,
            "built_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "builder": {"module": "spark.segment_index", "python": sys.version.split()[0],
                        "sqlite": sqlite3.sqlite_version},
            "source": {"database_name": database.name, "docs_count": n_docs,
                       "fts_count": n_fts, "content_sha256": content.hexdigest(),
                       "corpus_sha256": corpus_identity},
            "bm25": {"k1": BM25_K1, "b": BM25_B,
                     "column_weights": list(BM25_COLUMN_WEIGHTS),
                     "idf_floor": IDF_FLOOR, "score_sign": "negative",
                     "tie_break": "pmid_text_asc"},
            "tokenizer": dict(tokenizer_fingerprint(oracle),
                              indexed_columns=list(INDEXED_COLUMNS),
                              column_stride=COLUMN_STRIDE),
            "stats": {"n_docs": n_fts, "total_tokens": total_tokens, "avgdl": avgdl,
                      "n_terms": n_terms, "n_segments": len(segments),
                      "segment_size": segment_size, "nnz": nnz_total,
                      "n_positions": pos_total, "vocab_bytes_len": vocab_bytes_len,
                      "deletion_ledger_count": deletion_ledger_count},
            "segments": segments,
            "files": files,
        }
        _check_manifest_compat(manifest)
        bundle = _open_arrays(staging, manifest, verify_hashes=True)
        try:
            _check_always(bundle, manifest)
            _check_deep(bundle, manifest)
        finally:
            _release(bundle)
        with open(staging / "manifest.json", "w", encoding="utf-8") as handle:
            json.dump(manifest, handle, indent=1, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        _fsync_dir(staging)
        meta_db.close()
        meta_db = None
        scratch_path.unlink(missing_ok=True)
        scratch_path = None
        _promote(staging, out_dir)
        return manifest
    finally:
        source.close()
        oracle.close()
        if meta_db is not None:
            meta_db.close()
        if scratch_path is not None:
            scratch_path.unlink(missing_ok=True)
        shutil.rmtree(staging, ignore_errors=True)


# --------------------------------------------------------------------------
# Load-time validation
# --------------------------------------------------------------------------
@dataclass
class _SegmentArrays:
    meta: dict[str, object]
    vocab_bytes: memoryview
    vocab_offsets: memoryview
    term_offsets: memoryview
    deltas: memoryview
    tf: memoryview
    pos_offsets: memoryview
    positions: memoryview
    doc_lengths: memoryview


@dataclass
class _Bundle:
    pmids: memoryview
    doc_lengths: memoryview
    vocab_bytes: memoryview
    vocab_offsets: memoryview
    df: memoryview
    segments: list[_SegmentArrays]


_GLOBAL_FILES = (("pmids.npy", "u8"), ("doc_lengths.npy", "u4"),
                 ("vocab_bytes.npy", "u1"), ("vocab_offsets.npy", "u8"), ("df.npy", "u4"))
_SEGMENT_FILES = (("vocab_bytes.npy", "u1"), ("vocab_offsets.npy", "u8"),
                  ("term_offsets.npy", "u8"), ("post_deltas.npy", "u4"),
                  ("post_tf.npy", "u2"), ("post_pos_offsets.npy", "u8"),
                  ("positions.npy", "u4"), ("doc_lengths.npy", "u4"))
_SEG_FIELD = {"vocab_bytes.npy": "vocab_bytes", "vocab_offsets.npy": "vocab_offsets",
              "term_offsets.npy": "term_offsets", "post_deltas.npy": "deltas",
              "post_tf.npy": "tf", "post_pos_offsets.npy": "pos_offsets",
              "positions.npy": "positions", "doc_lengths.npy": "doc_lengths"}


def _require_int(value: object, name: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise CorruptIndexError(f"manifest field {name} must be a non-negative integer")
    return value


def _check_manifest_compat(manifest: dict[str, object]) -> None:
    required = {"kind", "format_version", "built_at_utc", "builder", "source", "bm25",
                "tokenizer", "stats", "segments", "files"}
    if not isinstance(manifest, dict) or not required.issubset(manifest):
        raise CorruptIndexError("manifest is missing required fields")
    if manifest["kind"] != FORMAT_KIND:
        raise IncompatibleIndexError(f"unsupported index kind: {manifest['kind']!r}")
    if manifest["format_version"] != FORMAT_VERSION:
        raise IncompatibleIndexError(
            f"unsupported format version: {manifest['format_version']!r}")
    bm25 = manifest["bm25"]
    if not isinstance(bm25, dict) or bm25 != {
        "k1": BM25_K1, "b": BM25_B, "column_weights": list(BM25_COLUMN_WEIGHTS),
        "idf_floor": IDF_FLOOR, "score_sign": "negative", "tie_break": "pmid_text_asc",
    }:
        raise IncompatibleIndexError("manifest BM25 configuration differs from this engine")
    tokenizer = manifest["tokenizer"]
    if not isinstance(tokenizer, dict) or tokenizer.get("name") != "sqlite-unicode61-oracle":
        raise IncompatibleIndexError("unsupported tokenizer declaration")
    if tokenizer.get("indexed_columns") != list(INDEXED_COLUMNS):
        raise IncompatibleIndexError("indexed columns differ from this engine")
    if tokenizer.get("column_stride") != COLUMN_STRIDE:
        raise IncompatibleIndexError("column stride differs from this engine")
    stats = manifest["stats"]
    if not isinstance(stats, dict):
        raise CorruptIndexError("manifest stats must be an object")
    for key in ("n_docs", "total_tokens", "n_terms", "n_segments", "segment_size",
                "nnz", "n_positions", "vocab_bytes_len"):
        _require_int(stats.get(key), f"stats.{key}")
    if stats["segment_size"] < 1 or stats["n_docs"] < 1:
        raise CorruptIndexError("manifest stats: empty corpus or segment_size")
    if not isinstance(stats.get("avgdl"), float) or not math.isfinite(stats["avgdl"]):
        raise CorruptIndexError("manifest stats.avgdl must be a finite float")
    segments = manifest["segments"]
    if not isinstance(segments, list) or len(segments) != stats["n_segments"]:
        raise CorruptIndexError("manifest segment count mismatch")
    expected_segments = (stats["n_docs"] + stats["segment_size"] - 1) // stats["segment_size"]
    if stats["n_segments"] != expected_segments:
        raise CorruptIndexError("manifest n_segments inconsistent with n_docs/segment_size")
    doc_sum = nnz_sum = pos_sum = 0
    for index, meta in enumerate(segments):
        if not isinstance(meta, dict):
            raise CorruptIndexError("manifest segment entry must be an object")
        if meta.get("name") != f"seg-{index:05d}":
            raise CorruptIndexError(f"invalid segment name at position {index}")
        for key in ("n_docs", "n_terms", "nnz", "n_positions", "vocab_bytes_len"):
            _require_int(meta.get(key), f"segments[{index}].{key}")
        expected_docs = min(stats["segment_size"],
                            stats["n_docs"] - index * stats["segment_size"])
        if meta["n_docs"] != expected_docs:
            raise CorruptIndexError(f"segment {index} n_docs mismatch")
        doc_sum += meta["n_docs"]
        nnz_sum += meta["nnz"]
        pos_sum += meta["n_positions"]
    if doc_sum != stats["n_docs"] or nnz_sum != stats["nnz"] or pos_sum != stats["n_positions"]:
        raise CorruptIndexError("manifest segment sums disagree with global stats")
    if stats["n_positions"] != stats["total_tokens"]:
        raise CorruptIndexError("manifest n_positions must equal total_tokens")
    if stats["avgdl"] != float(stats["total_tokens"]) / float(stats["n_docs"]):
        raise CorruptIndexError("manifest avgdl inconsistent with total_tokens/n_docs")


def _open_arrays(root: Path, manifest: dict[str, object], *,
                 verify_hashes: bool) -> _Bundle:
    stats = manifest["stats"]
    files = manifest["files"]
    if not isinstance(files, dict) or set(files) != {name for name, _ in _GLOBAL_FILES}:
        raise CorruptIndexError("manifest global file table is inconsistent")
    lengths = {"pmids.npy": stats["n_docs"], "doc_lengths.npy": stats["n_docs"],
               "vocab_bytes.npy": stats["vocab_bytes_len"],
               "vocab_offsets.npy": stats["n_terms"] + 1, "df.npy": stats["n_terms"]}
    opened: list[memoryview] = []
    views: dict[str, memoryview] = {}
    try:
        for name, dtype in _GLOBAL_FILES:
            entry = files[name]
            if (not isinstance(entry, dict) or entry.get("dtype") != dtype
                    or entry.get("length") != lengths[name]):
                raise CorruptIndexError(f"manifest file entry inconsistent: {name}")
            sha = entry.get("sha256") if verify_hashes else None
            if verify_hashes and not isinstance(sha, str):
                raise CorruptIndexError(f"manifest missing sha256 for {name}")
            views[name] = open_npy(root / name, dtype, lengths[name], sha)
            opened.append(views[name])
        segments: list[_SegmentArrays] = []
        for meta in manifest["segments"]:
            seg_files = meta.get("files")
            if not isinstance(seg_files, dict) or set(seg_files) != {
                    name for name, _ in _SEGMENT_FILES}:
                raise CorruptIndexError(f"segment {meta['name']} file table inconsistent")
            seg_lengths = {
                "vocab_bytes.npy": meta["vocab_bytes_len"],
                "vocab_offsets.npy": meta["n_terms"] + 1,
                "term_offsets.npy": meta["n_terms"] + 1,
                "post_deltas.npy": meta["nnz"], "post_tf.npy": meta["nnz"],
                "post_pos_offsets.npy": meta["nnz"] + 1,
                "positions.npy": meta["n_positions"], "doc_lengths.npy": meta["n_docs"]}
            seg_dir = root / "segments" / meta["name"]
            seg_views: dict[str, memoryview] = {}
            for name, dtype in _SEGMENT_FILES:
                entry = seg_files[name]
                if (not isinstance(entry, dict) or entry.get("dtype") != dtype
                        or entry.get("length") != seg_lengths[name]):
                    raise CorruptIndexError(
                        f"segment {meta['name']} file entry inconsistent: {name}")
                sha = entry.get("sha256") if verify_hashes else None
                if verify_hashes and not isinstance(sha, str):
                    raise CorruptIndexError(
                        f"segment {meta['name']} missing sha256 for {name}")
                seg_views[name] = open_npy(seg_dir / name, dtype, seg_lengths[name], sha)
                opened.append(seg_views[name])
            segments.append(_SegmentArrays(
                meta=meta, **{_SEG_FIELD[key]: view for key, view in seg_views.items()}))
        return _Bundle(pmids=views["pmids.npy"], doc_lengths=views["doc_lengths.npy"],
                       vocab_bytes=views["vocab_bytes.npy"],
                       vocab_offsets=views["vocab_offsets.npy"], df=views["df.npy"],
                       segments=segments)
    except BaseException:
        for view in opened:
            view.release()
        raise


def _release(bundle: _Bundle) -> None:
    for view in (bundle.pmids, bundle.doc_lengths, bundle.vocab_bytes,
                 bundle.vocab_offsets, bundle.df):
        view.release()
    for seg in bundle.segments:
        for view in (seg.vocab_bytes, seg.vocab_offsets, seg.term_offsets, seg.deltas,
                     seg.tf, seg.pos_offsets, seg.positions, seg.doc_lengths):
            view.release()


def _check_vocab(vocab_bytes: memoryview, vocab_offsets: memoryview, n_terms: int,
                 label: str) -> None:
    if vocab_offsets[0] != 0 or vocab_offsets[-1] != len(vocab_bytes):
        raise CorruptIndexError(f"{label}: vocab offsets endpoints invalid")
    previous_end = 0
    previous_term = b""
    for index in range(n_terms):
        start, end = vocab_offsets[index], vocab_offsets[index + 1]
        if start != previous_end:
            raise CorruptIndexError(f"{label}: vocab offsets not contiguous")
        if end <= start:
            raise CorruptIndexError(f"{label}: empty term in vocabulary")
        term = bytes(vocab_bytes[start:end])
        if index > 0 and term <= previous_term:
            raise CorruptIndexError(f"{label}: vocabulary not strictly sorted/unique")
        previous_end = end
        previous_term = term


def _check_always(bundle: _Bundle, manifest: dict[str, object]) -> None:
    stats = manifest["stats"]
    _check_vocab(bundle.vocab_bytes, bundle.vocab_offsets, stats["n_terms"], "global")
    for index in range(stats["n_terms"]):
        if bundle.df[index] < 1:
            raise CorruptIndexError("global DF contains a zero entry")
    previous = 0
    for pmid in bundle.pmids:
        if pmid <= previous:
            raise CorruptIndexError("pmids are not strictly increasing (duplicate PMID?)")
        previous = pmid
    if sum(bundle.doc_lengths) != stats["total_tokens"]:
        raise CorruptIndexError("document lengths do not sum to total_tokens")
    for seg in bundle.segments:
        label = seg.meta["name"]
        n_terms, nnz = seg.meta["n_terms"], seg.meta["nnz"]
        n_docs, n_positions = seg.meta["n_docs"], seg.meta["n_positions"]
        _check_vocab(seg.vocab_bytes, seg.vocab_offsets, n_terms, label)
        if seg.term_offsets[0] != 0 or seg.term_offsets[-1] != nnz:
            raise CorruptIndexError(f"{label}: term_offsets endpoints invalid")
        if seg.pos_offsets[0] != 0 or seg.pos_offsets[-1] != n_positions:
            raise CorruptIndexError(f"{label}: post_pos_offsets endpoints invalid")
        for index in range(n_terms):
            start, end = seg.term_offsets[index], seg.term_offsets[index + 1]
            if end <= start:
                raise CorruptIndexError(f"{label}: term with zero postings")
            run = 0
            for j in range(start, end):
                delta = seg.deltas[j]
                if delta < 1:
                    raise CorruptIndexError(f"{label}: non-positive posting delta")
                run += delta
                if run > n_docs:
                    raise CorruptIndexError(f"{label}: decoded doc id out of range")
                freq = seg.tf[j]
                if freq < 1:
                    raise CorruptIndexError(f"{label}: zero TF in postings")
                if seg.pos_offsets[j + 1] - seg.pos_offsets[j] != freq:
                    raise CorruptIndexError(f"{label}: position count != TF")
        for index in range(nnz):
            if seg.pos_offsets[index + 1] < seg.pos_offsets[index]:
                raise CorruptIndexError(f"{label}: post_pos_offsets not monotonic")


def _vocab_lookup(vocab_bytes: memoryview, vocab_offsets: memoryview,
                  n_terms: int, term: bytes) -> int | None:
    lo, hi = 0, n_terms
    while lo < hi:
        mid = (lo + hi) // 2
        candidate = bytes(vocab_bytes[vocab_offsets[mid]:vocab_offsets[mid + 1]])
        if candidate < term:
            lo = mid + 1
        elif candidate > term:
            hi = mid
        else:
            return mid
    return None


def _check_deep(bundle: _Bundle, manifest: dict[str, object]) -> None:
    stats = manifest["stats"]
    n_docs = stats["n_docs"]
    df_counter = array.array("I", [0]) * stats["n_terms"]
    length_counter = array.array("I", [0]) * n_docs
    base = 0
    for seg in bundle.segments:
        label = seg.meta["name"]
        n_docs_seg = seg.meta["n_docs"]
        for index in range(seg.meta["n_terms"]):
            term = bytes(seg.vocab_bytes[seg.vocab_offsets[index]:
                                       seg.vocab_offsets[index + 1]])
            gid = _vocab_lookup(bundle.vocab_bytes, bundle.vocab_offsets,
                                stats["n_terms"], term)
            if gid is None:
                raise CorruptIndexError(f"{label}: term missing from global vocabulary")
            start, end = seg.term_offsets[index], seg.term_offsets[index + 1]
            df_counter[gid] += end - start
            run = 0
            for j in range(start, end):
                run += seg.deltas[j]
                doc = base + run - 1
                length_counter[doc] += seg.tf[j]
                ps, pe = seg.pos_offsets[j], seg.pos_offsets[j + 1]
                previous = -1
                for pos in seg.positions[ps:pe]:
                    if pos <= previous or pos >= len(INDEXED_COLUMNS) * COLUMN_STRIDE:
                        raise CorruptIndexError(f"{label}: positions not ordered/in range")
                    previous = pos
        for local in range(n_docs_seg):
            if seg.doc_lengths[local] != bundle.doc_lengths[base + local]:
                raise CorruptIndexError(f"{label}: segment/global doc length mismatch")
        base += n_docs_seg
    for gid in range(stats["n_terms"]):
        if df_counter[gid] != bundle.df[gid]:
            raise CorruptIndexError("global DF disagrees with posting lists")
    for doc in range(n_docs):
        if length_counter[doc] != bundle.doc_lengths[doc]:
            raise CorruptIndexError("per-document TF sum disagrees with doc_lengths")


# --------------------------------------------------------------------------
# Query engine
# --------------------------------------------------------------------------
@dataclass
class QueryStats:
    """Separated, honestly-named query counters.

    segments_evaluated: segments in which at least one query term's posting
        list was actually read.
    segments_with_hits: segments that contributed at least one document to
        the final candidate set.
    matched_phrase_slots: query phrase slots (duplicates counted) with DF>0.
    matched_distinct_terms: distinct single-token query terms found in the
        global vocabulary.
    """

    phrase_slots: int = 0
    matched_phrase_slots: int = 0
    matched_distinct_terms: int = 0
    segments_evaluated: int = 0
    segments_with_hits: int = 0
    postings_scanned: int = 0
    positions_examined: int = 0
    candidate_docs: int = 0


def _phrase_occurrences(position_lists: Sequence[memoryview]) -> int:
    rest = [set(positions) for positions in position_lists[1:]]
    count = 0
    for pos in position_lists[0]:
        if all(pos + step in terms for step, terms in enumerate(rest, start=1)):
            count += 1
    return count


class SegmentIndex:
    """Read-only grouped mmap segment index with exact FTS5 BM25 parity."""

    def __init__(self, path: str | Path, *, verify_hashes: bool = True,
                 deep: bool = False,
                 expect_corpus_sha256: str | None = None) -> None:
        self.path = Path(path)
        manifest_path = self.path / "manifest.json"
        if not manifest_path.is_file():
            raise CorruptIndexError(f"manifest.json missing in {self.path}")
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except ValueError as exc:
            raise CorruptIndexError("manifest.json is not valid JSON") from exc
        _check_manifest_compat(manifest)
        if expect_corpus_sha256 is not None:
            self._check_corpus_binding(manifest, expect_corpus_sha256)
        self._oracle = Unicode61Oracle()
        try:
            fingerprint = tokenizer_fingerprint(self._oracle)
            if fingerprint["fingerprint_sha256"] != manifest["tokenizer"]["fingerprint_sha256"]:
                raise IncompatibleIndexError(
                    "local SQLite unicode61 tokenizer differs from the index build "
                    f"({sqlite3.sqlite_version} vs "
                    f"{manifest['tokenizer'].get('sqlite_version')}); rebuild the index")
            self.manifest = manifest
            self.n_docs = manifest["stats"]["n_docs"]
            self.avgdl = float(manifest["stats"]["avgdl"])
            self._bundle = _open_arrays(self.path, manifest, verify_hashes=verify_hashes)
            try:
                _check_always(self._bundle, manifest)
                if deep:
                    _check_deep(self._bundle, manifest)
            except BaseException:
                _release(self._bundle)
                raise
            self._seg_bases: list[int] = []
            running = 0
            for seg in self._bundle.segments:
                self._seg_bases.append(running)
                running += seg.meta["n_docs"]
        except BaseException:
            self._oracle.close()
            raise

    @staticmethod
    def _check_corpus_binding(manifest: dict[str, object],
                              expect_corpus_sha256: str) -> None:
        """Fail closed unless the manifest proves this exact corpus identity."""
        if (not isinstance(expect_corpus_sha256, str)
                or not expect_corpus_sha256.strip()):
            raise ValueError("expect_corpus_sha256 must be a non-empty string")
        source_meta = manifest.get("source")
        bound = (
            source_meta.get("corpus_sha256")
            if isinstance(source_meta, dict) else None
        )
        if not isinstance(bound, str) or not bound.strip():
            raise CorpusIdentityMismatchError(
                "index manifest does not record the source corpus identity "
                "(source.corpus_sha256 missing); rebuild the index with the "
                "current builder before binding it to a database"
            )
        if bound != expect_corpus_sha256:
            raise CorpusIdentityMismatchError(
                f"segment index was built over corpus {bound[:16]}... but the "
                f"database identity is {expect_corpus_sha256[:16]}...; refusing "
                "to rank an outdated index against this database (fail closed)"
            )

    def close(self) -> None:
        _release(self._bundle)
        self._oracle.close()

    def __enter__(self) -> SegmentIndex:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def _resolve_mode(self, match_mode: str | None) -> str:
        if match_mode is None:
            match_mode = "or"
        if match_mode not in {"and", "or", "narrow"}:
            raise ValueError("match_mode must be 'and', 'or' or 'narrow'")
        return match_mode

    def _prepare_phrases(self, query: str, match_mode: str) -> list[list[str]]:
        tokens = query.split()
        if len(query) > MAX_QUERY_CHARS or len(tokens) > MAX_QUERY_TOKENS:
            raise ValueError(
                f"query must not exceed {MAX_QUERY_CHARS} characters or "
                f"{MAX_QUERY_TOKENS} tokens")
        if match_mode == "narrow":
            tokens = [token for token in tokens
                      if _generic_lookup_form(token) not in GENERIC_QUERY_WORDS]
            if not tokens:
                raise ValueError("query contains only generic words; nothing left to search")
        return [self._oracle.tokenize(token) for token in tokens]

    def _phrase_data(self, phrase: list[str], touched: set[int],
                     stats: QueryStats) -> tuple[int, dict[int, int]]:
        if not phrase:
            return 0, {}
        encoded = [term.encode("utf-8") for term in phrase]
        freqs: dict[int, int] = {}
        if len(phrase) == 1:
            gid = _vocab_lookup(self._bundle.vocab_bytes, self._bundle.vocab_offsets,
                                self.manifest["stats"]["n_terms"], encoded[0])
            if gid is None:
                return 0, {}
            df = int(self._bundle.df[gid])
            for si, seg in enumerate(self._bundle.segments):
                loc = _vocab_lookup(seg.vocab_bytes, seg.vocab_offsets,
                                    seg.meta["n_terms"], encoded[0])
                if loc is None:
                    continue
                touched.add(si)
                start, end = seg.term_offsets[loc], seg.term_offsets[loc + 1]
                stats.postings_scanned += end - start
                base = self._seg_bases[si]
                doc = -1
                for j in range(start, end):
                    doc += seg.deltas[j]
                    freqs[base + doc] = int(seg.tf[j])
            if len(freqs) != df:
                raise CorruptIndexError(f"DF mismatch for term {phrase[0]!r} at query time")
            return df, freqs
        df = 0
        for si, seg in enumerate(self._bundle.segments):
            locs = [_vocab_lookup(seg.vocab_bytes, seg.vocab_offsets,
                                  seg.meta["n_terms"], term) for term in encoded]
            if any(loc is None for loc in locs):
                continue
            touched.add(si)
            ranges = [(seg.term_offsets[loc], seg.term_offsets[loc + 1]) for loc in locs]
            stats.postings_scanned += sum(end - start for start, end in ranges)
            maps: list[dict[int, int]] = []
            for start, end in ranges:
                mapping: dict[int, int] = {}
                doc = -1
                for j in range(start, end):
                    doc += seg.deltas[j]
                    mapping[doc] = j
                maps.append(mapping)
            common = set(maps[0])
            for mapping in maps[1:]:
                common &= mapping.keys()
            base = self._seg_bases[si]
            for doc in sorted(common):
                position_lists = []
                for mapping in maps:
                    j = mapping[doc]
                    ps, pe = seg.pos_offsets[j], seg.pos_offsets[j + 1]
                    position_lists.append(seg.positions[ps:pe])
                    stats.positions_examined += pe - ps
                count = _phrase_occurrences(position_lists)
                if count:
                    freqs[base + doc] = count
                    df += 1
        return df, freqs

    def _evaluate(
        self,
        query: str,
        match_mode: str,
        *,
        sort_results: bool = True,
        top_k: int | None = None,
    ):
        phrases = self._prepare_phrases(query, match_mode)
        stats = QueryStats(phrase_slots=len(phrases))
        touched: set[int] = set()
        phrase_data = [self._phrase_data(phrase, touched, stats) for phrase in phrases]
        stats.matched_phrase_slots = sum(1 for df, _ in phrase_data if df > 0)
        stats.matched_distinct_terms = len({
            phrase[0] for phrase in phrases if len(phrase) == 1
            and _vocab_lookup(self._bundle.vocab_bytes, self._bundle.vocab_offsets,
                              self.manifest["stats"]["n_terms"],
                              phrase[0].encode("utf-8")) is not None})
        if match_mode in ("and", "narrow"):
            if not phrase_data or any(df == 0 for df, _ in phrase_data):
                candidates: set[int] = set()
            else:
                ordered_postings = sorted(phrase_data, key=lambda item: len(item[1]))
                candidates = set(ordered_postings[0][1])
                for _df, freqs in ordered_postings[1:]:
                    if not candidates:
                        break
                    candidates &= freqs.keys()
        else:
            candidates = set()
            for _df, freqs in phrase_data:
                candidates |= freqs.keys()
        idfs = []
        for df, _freqs in phrase_data:
            idf = math.log((self.n_docs - df + 0.5) / (df + 0.5))
            if idf <= 0.0:
                idf = IDF_FLOOR
            idfs.append(idf)

        def score_candidates():
            for doc in candidates:
                length = float(self._bundle.doc_lengths[doc])
                score = 0.0
                for (_df, freqs), idf in zip(phrase_data, idfs, strict=True):
                    freq = float(freqs.get(doc, 0))
                    score += idf * (
                        (freq * (BM25_K1 + 1.0))
                        / (freq + BM25_K1 * (1 - BM25_B + BM25_B * length / self.avgdl)))
                yield (-1.0 * score, str(self._bundle.pmids[doc]), doc)

        # Interactive top-K search must not retain one scored tuple per
        # candidate. nsmallest consumes this generator and keeps only O(K)
        # scored rows, while exhaustive evaluation paths still materialize
        # their complete ranking for parity and rank/explain operations.
        if top_k is not None:
            if not isinstance(top_k, int) or isinstance(top_k, bool) or top_k < 1:
                raise ValueError("top_k must be a positive integer")
            scored = heapq.nsmallest(top_k, score_candidates())
        else:
            scored = list(score_candidates())
            if sort_results:
                scored.sort()

        stats.candidate_docs = len(candidates)
        stats.segments_evaluated = len(touched)
        stats.segments_with_hits = len({
            bisect.bisect_right(self._seg_bases, doc) - 1 for doc in candidates})
        return phrases, phrase_data, idfs, scored, stats

    def search(self, query: str, limit: int = 100, *,
               match_mode: str | None = None) -> list[dict[str, object]]:
        rows, _stats = self.search_with_stats(query, limit, match_mode=match_mode)
        return rows

    def search_with_stats(self, query: str, limit: int = 100, *,
                          match_mode: str | None = None
                          ) -> tuple[list[dict[str, object]], QueryStats]:
        settings = load_settings()
        if not isinstance(query, str) or not query.strip():
            raise ValueError("query must not be empty")
        match_mode = self._resolve_mode(match_mode)
        if not 1 <= limit <= settings.max_search_limit:
            raise ValueError(f"limit must be between 1 and {settings.max_search_limit}")
        _phrases, _data, _idfs, top, stats = self._evaluate(
            query, match_mode, sort_results=False, top_k=limit
        )
        return [{"pmid": pmid, "score": score} for score, pmid, _doc in top], stats

    def evaluate_all(self, query: str, *,
                     match_mode: str | None = None
                     ) -> tuple[list[tuple[str, float]], QueryStats]:
        """Return every matching ``(pmid, score)`` in exact BM25 order (no limit).

        Intended for development parity harnesses comparing the segment index
        against the reference FTS5 engine without a hidden truncation cap.
        """
        if not isinstance(query, str) or not query.strip():
            raise ValueError("query must not be empty")
        resolved = self._resolve_mode(match_mode)
        _phrases, _data, _idfs, scored, stats = self._evaluate(query, resolved)
        return [(pmid, score) for score, pmid, _doc in scored], stats

    def rank_of(self, query: str, pmid: str | int, *,
                match_mode: str | None = None) -> dict[str, object]:
        """Exact 1-based rank of ``pmid`` in the full candidate ordering."""
        if not isinstance(query, str) or not query.strip():
            raise ValueError("query must not be empty")
        canonical = str(fts_rowid(pmid))
        match_mode = self._resolve_mode(match_mode)
        _phrases, _data, _idfs, scored, _stats = self._evaluate(query, match_mode)
        for rank, (score, candidate, _doc) in enumerate(scored, start=1):
            if candidate == canonical:
                return {"pmid": canonical, "rank": rank, "score": score,
                        "candidates": len(scored)}
        return {"pmid": canonical, "rank": None, "score": None, "candidates": len(scored)}

    def explain(self, query: str, pmid: str | int, *,
                match_mode: str | None = None) -> dict[str, object]:
        """Per-phrase BM25 contribution breakdown for one document."""
        if not isinstance(query, str) or not query.strip():
            raise ValueError("query must not be empty")
        canonical = str(fts_rowid(pmid))
        match_mode = self._resolve_mode(match_mode)
        phrases, phrase_data, idfs, scored, _stats = self._evaluate(query, match_mode)
        target = int(canonical)
        doc = bisect.bisect_left(self._bundle.pmids, target)
        if doc >= len(self._bundle.pmids) or self._bundle.pmids[doc] != target:
            raise ValueError(f"PMID {canonical} is not in the index")
        length = float(self._bundle.doc_lengths[doc])
        contributions = []
        score = 0.0
        for phrase, (df, freqs), idf in zip(phrases, phrase_data, idfs, strict=True):
            freq = float(freqs.get(doc, 0))
            contribution = idf * (
                (freq * (BM25_K1 + 1.0))
                / (freq + BM25_K1 * (1 - BM25_B + BM25_B * length / self.avgdl)))
            score += contribution
            contributions.append({"phrase": phrase, "df": df, "idf": idf,
                                  "freq": freq, "contribution": contribution})
        rank = next((rank for rank, (_s, p, _d) in enumerate(scored, start=1)
                     if p == canonical), None)
        return {"pmid": canonical, "match_mode": match_mode, "doc_length": length,
                "avgdl": self.avgdl, "n_docs": self.n_docs, "score": -1.0 * score,
                "rank": rank, "candidates": len(scored), "contributions": contributions}


def validate_index(path: str | Path, *, deep: bool = True) -> dict[str, object]:
    """Fully validate an index directory; returns its manifest stats."""
    with SegmentIndex(path, verify_hashes=True, deep=deep) as index:
        return dict(index.manifest["stats"])

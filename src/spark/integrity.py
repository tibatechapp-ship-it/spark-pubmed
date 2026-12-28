"""Validation gate executed before a staging snapshot can be promoted.

The gate re-derives invariants from the staged database instead of
trusting import counters: SQLite structural integrity, agreement between
the document table and the full-text index, journal completeness, the
expected document total and a bounded hash spot check of stored records.
Promotion is refused unless every check passes, so a run that produced a
different corpus than it journaled can never replace the active snapshot.
"""
from __future__ import annotations

import hashlib
import json
import random
import sqlite3
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path

from spark.ingest import fts_rowid
from spark.provenance import is_schema_v3

HASH_SAMPLE_SIZE = 25


@dataclass(frozen=True)
class CheckResult:
    """One gate check: what was verified and what was observed."""

    name: str
    ok: bool
    detail: str


@dataclass(frozen=True)
class ValidationReport:
    """The set of checks run against one staged snapshot."""

    checks: tuple[CheckResult, ...] = ()

    @property
    def ok(self) -> bool:
        return all(check.ok for check in self.checks)

    @property
    def failures(self) -> tuple[CheckResult, ...]:
        return tuple(check for check in self.checks if not check.ok)

    def as_dict(self) -> dict[str, object]:
        return {"ok": self.ok, "checks": [asdict(check) for check in self.checks]}


def validate_snapshot(
    database: str | Path,
    expected_docs: int | None = None,
    hash_sample_size: int = HASH_SAMPLE_SIZE,
    content_sample_size: int | None = None,
    seed: int = 0,
) -> ValidationReport:
    """Run the full gate against ``database`` and return every check result.

    ``content_sample_size=None`` compares every document's indexed fields; a
    positive value bounds that one probe to a deterministic evenly-spaced
    sample (see :func:`_probe_fts_content_alignment`). ``seed`` controls the
    reproducible record-hash sample: the same seed verifies the exact same
    PMID set while a different seed rotates it (G-075). Every other probe is
    unaffected.
    """
    connection = sqlite3.connect(database)
    checks: list[CheckResult] = []
    try:
        probes: list[tuple[str, Callable[[], tuple[bool, str]]]] = [
            ("sqlite_integrity", lambda: _probe_sqlite_integrity(connection)),
            ("journal_clean", lambda: _probe_journal_clean(connection)),
            ("index_alignment", lambda: _probe_index_alignment(connection)),
            (
                "fts_content_alignment",
                lambda: _probe_fts_content_alignment(connection, content_sample_size),
            ),
            ("deletion_exclusivity", lambda: _probe_deletion_exclusivity(connection)),
            ("fts_structure", lambda: _probe_fts_structure(connection)),
            ("expected_docs", lambda: _probe_expected_docs(connection, expected_docs)),
            (
                "record_hash_sample",
                lambda: _probe_record_hashes(connection, hash_sample_size, seed),
            ),
        ]
        for name, probe in probes:
            try:
                ok, detail = probe()
            except (sqlite3.Error, ValueError, TypeError) as exc:
                ok, detail = False, f"{type(exc).__name__}: {exc}"
            checks.append(CheckResult(name=name, ok=ok, detail=detail))
    finally:
        connection.close()
    return ValidationReport(checks=tuple(checks))


def _probe_sqlite_integrity(connection: sqlite3.Connection) -> tuple[bool, str]:
    rows = connection.execute("PRAGMA integrity_check").fetchall()
    messages = [str(row[0]) for row in rows]
    ok = messages == ["ok"]
    return ok, "; ".join(messages) if not ok else "database passes integrity_check"


def _probe_journal_clean(connection: sqlite3.Connection) -> tuple[bool, str]:
    runs = connection.execute(
        "SELECT COUNT(*) FROM ingest_runs WHERE finished_at=''"
    ).fetchone()[0]
    dangling_files = connection.execute(
        "SELECT COUNT(*) FROM ingest_files WHERE finished_at='' OR status='in_progress'"
    ).fetchone()[0]
    ok = runs == 0 and dangling_files == 0
    return ok, f"unfinished runs={runs}, dangling file rows={dangling_files}"


def _probe_index_alignment(connection: sqlite3.Connection) -> tuple[bool, str]:
    docs = connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
    fts = connection.execute("SELECT COUNT(*) FROM docs_fts").fetchone()[0]
    orphans = connection.execute(
        "SELECT COUNT(*) FROM docs_fts AS f "
        "WHERE NOT EXISTS (SELECT 1 FROM docs AS d WHERE d.pmid = f.pmid)"
    ).fetchone()[0]
    # Fast path: canonical SPARK databases store docs_fts.rowid == fts_rowid(pmid),
    # so checking unindexed docs via rowid is O(N). Legacy fixtures with auto-rowids
    # fall back to an O(N log N) merge check instead of an O(N^2) unindexed scan.
    misaligned = connection.execute(
        "SELECT EXISTS(SELECT 1 FROM docs_fts WHERE rowid != CAST(pmid AS INTEGER))"
    ).fetchone()[0]
    if not misaligned:
        unindexed = connection.execute(
            "SELECT COUNT(*) FROM docs AS d "
            "WHERE NOT EXISTS ("
            "SELECT 1 FROM docs_fts AS f "
            "WHERE f.rowid = CAST(d.pmid AS INTEGER) AND f.pmid = d.pmid)"
        ).fetchone()[0]
    else:
        fts_pmids = {
            str(row[0]) for row in connection.execute("SELECT pmid FROM docs_fts")
        }
        unindexed = sum(
            1
            for row in connection.execute("SELECT pmid FROM docs")
            if str(row[0]) not in fts_pmids
        )
    duplicate_fts = connection.execute(
        "SELECT COUNT(*) - COUNT(DISTINCT pmid) FROM docs_fts"
    ).fetchone()[0]
    # Bidirectional cardinality: equal totals plus zero orphans still passes a
    # swap (one duplicated PMID replacing one missing PMID), so both directions
    # are checked independently, one row per PMID each way.
    ok = docs == fts and orphans == 0 and unindexed == 0 and duplicate_fts == 0
    detail = (
        f"docs={docs}, fts_rows={fts}, orphan_fts_rows={orphans}, "
        f"unindexed_docs={unindexed}, duplicate_fts_pmids={duplicate_fts}"
    )
    return ok, detail


def _probe_fts_structure(connection: sqlite3.Connection) -> tuple[bool, str]:
    connection.execute("SAVEPOINT fts_probe")
    try:
        connection.execute("INSERT INTO docs_fts(docs_fts) VALUES('integrity-check')")
        return True, "fts5 index structure verified"
    finally:
        connection.execute("ROLLBACK TO fts_probe")
        connection.execute("RELEASE fts_probe")


def _fts_mismatch_fields(
    title: str,
    abstract: str,
    mesh_json: str,
    fts_title: str,
    fts_abstract: str,
    fts_mesh: str,
    *,
    v3_schema: bool = False,
) -> list[str] | None:
    """Return the indexed fields that disagree with the document, or ``None``."""
    try:
        mesh = json.loads(mesh_json)
        expected_mesh = mesh_json if v3_schema else " ".join(str(term) for term in mesh)
    except (TypeError, ValueError):
        return ["mesh_json"]
    fields: list[str] = []
    if title != fts_title:
        fields.append("title")
    if abstract != fts_abstract:
        fields.append("abstract")
    if expected_mesh != fts_mesh:
        fields.append("mesh")
    return fields or None


def _probe_fts_content_alignment(
    connection: sqlite3.Connection, sample_size: int | None = None
) -> tuple[bool, str]:
    """Compare indexed fields with their authoritative SQLite documents.

    ``sample_size=None`` (the default) keeps the full per-document comparison.
    A positive value below the document total bounds the probe to a
    deterministic evenly-spaced sample over ``ORDER BY pmid`` — useful near
    full-corpus scale where the per-row join dominates gate time. Unsampled
    rows are not verified, so the detail string states the exact coverage and
    reports never over-claim. Record hashes stay sampled independently by
    ``_probe_record_hashes``.
    """
    if sample_size is not None and sample_size < 1:
        raise ValueError("content_sample_size must be at least 1 when set")
    v3_schema = is_schema_v3(connection)
    total = connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
    checked = mismatches = 0
    examples: list[str] = []
    if sample_size is None or sample_size >= total or total == 0:
        misaligned = connection.execute(
            "SELECT EXISTS(SELECT 1 FROM docs_fts WHERE rowid != CAST(pmid AS INTEGER))"
        ).fetchone()[0]
        if not misaligned:
            cursor = connection.execute(
                """SELECT d.pmid, d.title, d.abstract, d.mesh_json,
                          f.pmid, f.title, f.abstract, f.mesh
                   FROM docs AS d
                   LEFT JOIN docs_fts AS f ON f.rowid = CAST(d.pmid AS INTEGER)"""
            )
            for (
                pmid,
                title,
                abstract,
                mesh_json,
                fts_pmid,
                fts_title,
                fts_abstract,
                fts_mesh,
            ) in cursor:
                checked += 1
                if fts_pmid is None or str(fts_pmid) != str(pmid):
                    mismatches += 1
                    if len(examples) < 5:
                        reason = (
                            "missing from docs_fts"
                            if fts_pmid is None
                            else "rowid/pmid mismatch"
                        )
                        examples.append(f"{pmid}: {reason}")
                    continue
                fields = _fts_mismatch_fields(
                    str(title), str(abstract), str(mesh_json),
                    str(fts_title), str(fts_abstract), str(fts_mesh),
                    v3_schema=v3_schema,
                )
                if fields:
                    mismatches += 1
                    if len(examples) < 5:
                        examples.append(f"{pmid}: mismatched {','.join(fields)}")
        else:
            # Streaming O(N log N) merge-join for legacy auto-rowid docs_fts tables.
            docs_iter = iter(
                connection.execute(
                    "SELECT pmid, title, abstract, mesh_json FROM docs ORDER BY pmid"
                )
            )
            fts_iter = iter(
                connection.execute(
                    "SELECT pmid, title, abstract, mesh FROM docs_fts ORDER BY pmid"
                )
            )
            doc_row = next(docs_iter, None)
            fts_row = next(fts_iter, None)
            while doc_row is not None:
                doc_pmid = str(doc_row[0])
                while fts_row is not None and str(fts_row[0]) < doc_pmid:
                    fts_row = next(fts_iter, None)
                checked += 1
                if fts_row is None or str(fts_row[0]) != doc_pmid:
                    mismatches += 1
                    if len(examples) < 5:
                        examples.append(f"{doc_pmid}: missing from docs_fts")
                else:
                    fields = _fts_mismatch_fields(
                        str(doc_row[1]), str(doc_row[2]), str(doc_row[3]),
                        str(fts_row[1]), str(fts_row[2]), str(fts_row[3]),
                        v3_schema=v3_schema,
                    )
                    if fields:
                        mismatches += 1
                        if len(examples) < 5:
                            examples.append(f"{doc_pmid}: mismatched {','.join(fields)}")
                    fts_row = next(fts_iter, None)
                doc_row = next(docs_iter, None)
        detail = f"checked={checked}, content_mismatches={mismatches}"
    else:
        assert sample_size is not None
        step = total / sample_size
        targets = {int(i * step) for i in range(sample_size)}
        cursor = connection.execute(
            "SELECT pmid, title, abstract, mesh_json FROM docs ORDER BY pmid"
        )
        for index, (pmid, title, abstract, mesh_json) in enumerate(cursor):
            if index not in targets:
                continue
            fts_row = connection.execute(
                "SELECT title, abstract, mesh FROM docs_fts WHERE rowid=?",
                (fts_rowid(str(pmid)),),
            ).fetchone()
            checked += 1
            if fts_row is None:
                mismatches += 1
                if len(examples) < 5:
                    examples.append(f"{pmid}: missing from docs_fts")
                continue
            fields = _fts_mismatch_fields(
                str(title), str(abstract), str(mesh_json),
                str(fts_row[0]), str(fts_row[1]), str(fts_row[2]),
                v3_schema=v3_schema,
            )
            if fields:
                mismatches += 1
                if len(examples) < 5:
                    examples.append(f"{pmid}: mismatched {','.join(fields)}")
        detail = (
            f"sampled={checked} of {total}, content_mismatches={mismatches} "
            "(unsampled rows not verified)"
        )
    if examples:
        detail += "; examples=" + "; ".join(examples)
    return mismatches == 0, detail


def _probe_deletion_exclusivity(connection: sqlite3.Connection) -> tuple[bool, str]:
    """A PMID must be active or tombstoned, never both."""
    rows = connection.execute(
        """SELECT d.pmid
           FROM docs AS d
           INNER JOIN deletion_ledger AS tombstone ON tombstone.pmid = d.pmid
           ORDER BY d.pmid
           LIMIT 5"""
    ).fetchall()
    count = connection.execute(
        """SELECT COUNT(*)
           FROM docs AS d
           INNER JOIN deletion_ledger AS tombstone ON tombstone.pmid = d.pmid"""
    ).fetchone()[0]
    examples = ", ".join(str(row[0]) for row in rows)
    detail = f"active_tombstone_conflicts={count}"
    if examples:
        detail += f"; pmids={examples}"
    return count == 0, detail


def _probe_expected_docs(
    connection: sqlite3.Connection, expected_docs: int | None
) -> tuple[bool, str]:
    if expected_docs is None:
        return True, "document total not asserted"
    actual = connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
    return actual == expected_docs, f"docs={actual}, expected={expected_docs}"


def _probe_record_hashes(
    connection: sqlite3.Connection, hash_sample_size: int, seed: int = 0
) -> tuple[bool, str]:
    if hash_sample_size < 1:
        raise ValueError("hash_sample_size must be at least 1")
    total = connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
    if total == 0:
        return True, "no documents to sample"
    # Seeded sample (G-075): a deterministic RNG over PMID order reproduces the
    # exact same verified set for the same seed — gate reports stay auditable
    # and comparable — while a different seed rotates the sampled PMIDs, so
    # drift anywhere in the corpus eventually falls inside a sample instead of
    # a fixed ORDER BY prefix being re-verified forever.
    pmids = [str(row[0]) for row in connection.execute("SELECT pmid FROM docs ORDER BY pmid")]
    sample = sorted(random.Random(seed).sample(pmids, min(hash_sample_size, len(pmids))))
    placeholders = ",".join("?" for _ in sample)
    rows = connection.execute(
        f"""SELECT pmid, title, abstract, doi, pmcid, mesh_json, content_sha256
        FROM docs WHERE pmid IN ({placeholders})""",
        sample,
    ).fetchall()
    for pmid, title, abstract, doi, pmcid, mesh_json, stored in rows:
        mesh = json.loads(mesh_json)
        payload = json.dumps(
            [pmid, title, abstract, doi, pmcid, mesh],
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode()
        if hashlib.sha256(payload).hexdigest() != stored:
            return False, f"record {pmid} content hash does not match stored digest"
    return True, (
        f"verified {len(rows)} of {total} record hashes seed={seed}: " + ",".join(sample)
    )

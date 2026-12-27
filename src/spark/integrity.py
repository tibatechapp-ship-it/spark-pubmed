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
    seed: int = 0,
) -> ValidationReport:
    """Run the full gate against ``database`` and return every check result."""
    connection = sqlite3.connect(database)
    checks: list[CheckResult] = []
    try:
        probes: list[tuple[str, Callable[[], tuple[bool, str]]]] = [
            ("sqlite_integrity", lambda: _probe_sqlite_integrity(connection)),
            ("journal_clean", lambda: _probe_journal_clean(connection)),
            ("index_alignment", lambda: _probe_index_alignment(connection)),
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
        "SELECT COUNT(*) FROM docs_fts WHERE pmid NOT IN (SELECT pmid FROM docs)"
    ).fetchone()[0]
    unindexed = connection.execute(
        "SELECT COUNT(*) FROM docs WHERE pmid NOT IN (SELECT pmid FROM docs_fts)"
    ).fetchone()[0]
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
    # Deterministic seeded sample: reproducible run-to-run on the same
    # database (ORDER BY RANDOM() is neither reproducible nor auditable),
    # while still rotating coverage away from a frozen oldest-first ordering.
    # The verified PMIDs are recorded in the check detail, so every run logs
    # exactly which records it attested.
    total = connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
    if total == 0:
        return True, "no documents to sample"
    size = min(hash_sample_size, total)
    rowids = sorted(random.Random(seed).sample(range(1, total + 1), size))
    marks = ",".join("?" * len(rowids))
    rows = connection.execute(
        f"""SELECT pmid, title, abstract, doi, pmcid, mesh_json, content_sha256
        FROM docs WHERE rowid IN ({marks})""",
        rowids,
    ).fetchall()
    verified: list[str] = []
    for pmid, title, abstract, doi, pmcid, mesh_json, stored in rows:
        mesh = json.loads(mesh_json)
        payload = json.dumps(
            [pmid, title, abstract, doi, pmcid, mesh],
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode()
        if hashlib.sha256(payload).hexdigest() != stored:
            return False, f"record {pmid} content hash does not match stored digest"
        verified.append(str(pmid))
    return True, (
        f"verified {len(verified)} record hashes (seed={seed}): {','.join(verified)}"
    )

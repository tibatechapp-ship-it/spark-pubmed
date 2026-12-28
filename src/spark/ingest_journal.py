"""Append-only ingestion journal stored inside each snapshot database.

Every attempt to apply a source file is recorded in the same SQLite
database as the records it produces, so an applied file and its journal
row commit atomically: a crash rolls both back and the file is simply
retried on resume. Decisions that do not change documents (duplicates,
rejections, quarantines) are committed separately as the documented audit
trail, and the highest applied sequence per release is the resume point.

Read helpers tolerate databases created before the journal existed, so an
index built with the plain ``spark ingest`` command can still be probed
without writing to the active snapshot.
"""
from __future__ import annotations

import sqlite3
from datetime import UTC, datetime
from typing import Any

APPLIED = "applied"
SKIPPED_DUPLICATE = "skipped_duplicate"
REJECTED_STALE = "rejected_stale"
REJECTED_GAP = "rejected_gap"
REJECTED_UNRECOGNIZED = "rejected_unrecognized"
QUARANTINED = "quarantined"
SUPERSEDED = "superseded"

JOURNAL_SCHEMA_VERSION = 2

# Dialect lock for version 2: ``ingest_files`` carries ``records_rejected``
# (count of records rejected from one file). The hardening branch (PR #26)
# ships a DIFFERENT dialect that also claims version 2, with a
# ``records_rejected_invalid`` column instead. Merging it requires bumping
# this constant to 3 plus a migration mapping the column names —
# tests/test_journal_dialect_lock.py pins this contract so a merge cannot
# silently collide two schemas under one version number.

RUN_APPLIED = "applied"
RUN_ABORTED = "aborted"
RUN_GATE_FAILED = "gate_failed"


def utcnow_iso() -> str:
    """Return the current UTC time as a sortable ISO-8601 string."""
    return datetime.now(UTC).isoformat(timespec="seconds")


def initialize_journal(connection: sqlite3.Connection) -> None:
    """Create the run and file journal tables (no-op when present)."""
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS ingest_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            mode TEXT NOT NULL,
            docs_count_before INTEGER NOT NULL,
            started_at TEXT NOT NULL,
            finished_at TEXT NOT NULL DEFAULT '',
            outcome TEXT NOT NULL DEFAULT ''
        );
        CREATE TABLE IF NOT EXISTS ingest_files (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id INTEGER NOT NULL,
            filename TEXT NOT NULL,
            kind TEXT NOT NULL,
            release TEXT NOT NULL,
            sequence INTEGER NOT NULL,
            sha256 TEXT NOT NULL,
            size_bytes INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL,
            detail TEXT NOT NULL DEFAULT '',
            records_upserted INTEGER NOT NULL DEFAULT 0,
            records_new INTEGER NOT NULL DEFAULT 0,
            records_revised INTEGER NOT NULL DEFAULT 0,
            records_deleted INTEGER NOT NULL DEFAULT 0,
            records_skipped_empty INTEGER NOT NULL DEFAULT 0,
            records_rejected INTEGER NOT NULL DEFAULT 0,
            started_at TEXT NOT NULL DEFAULT '',
            finished_at TEXT NOT NULL DEFAULT '',
            FOREIGN KEY (run_id) REFERENCES ingest_runs(id)
        );
        CREATE INDEX IF NOT EXISTS ingest_files_sha ON ingest_files(sha256);
        CREATE UNIQUE INDEX IF NOT EXISTS ingest_files_applied_once
            ON ingest_files(sha256) WHERE status = 'applied';
        CREATE INDEX IF NOT EXISTS ingest_files_state
            ON ingest_files(kind, release, sequence, status);
        """
    )
    columns = {row[1] for row in connection.execute("PRAGMA table_info(ingest_files)")}
    if "records_rejected" not in columns:
        connection.execute(
            "ALTER TABLE ingest_files ADD COLUMN records_rejected INTEGER NOT NULL DEFAULT 0"
        )
    connection.execute(f"PRAGMA user_version={JOURNAL_SCHEMA_VERSION}")


def _rows(cursor: sqlite3.Cursor) -> list[dict[str, Any]]:
    columns = [column[0] for column in cursor.description]
    return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]


def record_run_start(connection: sqlite3.Connection, mode: str, docs_count_before: int) -> int:
    cursor = connection.execute(
        "INSERT INTO ingest_runs(mode, docs_count_before, started_at) VALUES (?, ?, ?)",
        (mode, docs_count_before, utcnow_iso()),
    )
    assert cursor.lastrowid is not None  # always set after INSERT
    return int(cursor.lastrowid)


def record_run_finish(connection: sqlite3.Connection, run_id: int, outcome: str) -> None:
    connection.execute(
        "UPDATE ingest_runs SET finished_at=?, outcome=? WHERE id=?",
        (utcnow_iso(), outcome, run_id),
    )


def record_file_applied(
    connection: sqlite3.Connection,
    run_id: int,
    source: Any,
    counters: dict[str, int],
    started_at: str,
) -> None:
    """Insert the applied row. MUST be called inside the file's transaction."""
    connection.execute(
        """INSERT INTO ingest_files(
               run_id, filename, kind, release, sequence, sha256, size_bytes,
               status, detail, records_upserted, records_new, records_revised,
               records_deleted, records_skipped_empty, records_rejected, started_at, finished_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            run_id,
            source.filename,
            source.kind,
            source.release,
            source.sequence,
            source.sha256,
            source.size_bytes,
            APPLIED,
            "",
            counters["upserted"],
            counters["new"],
            counters["revised"],
            counters["deleted"],
            counters["skipped_empty"],
            counters["rejected"],
            started_at,
            utcnow_iso(),
        ),
    )


def record_decision(
    connection: sqlite3.Connection,
    run_id: int,
    filename: str,
    status: str,
    detail: str,
    kind: str = "",
    release: str = "",
    sequence: int = 0,
    sha256: str = "",
    size_bytes: int = 0,
) -> None:
    """Record a decision that does not change documents (audit trail)."""
    connection.execute(
        """INSERT INTO ingest_files(
               run_id, filename, kind, release, sequence, sha256, size_bytes,
               status, detail, started_at, finished_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (
            run_id,
            filename,
            kind,
            release,
            sequence,
            sha256,
            size_bytes,
            status,
            detail,
            utcnow_iso(),
            utcnow_iso(),
        ),
    )


def find_applied_sha(connection: sqlite3.Connection | None, digest: str) -> dict[str, Any] | None:
    """Return the applied journal row with this content digest, if any."""
    if connection is None:
        return None
    try:
        rows = _rows(
            connection.execute(
                "SELECT id, filename, run_id FROM ingest_files WHERE sha256=? AND status=? LIMIT 1",
                (digest, APPLIED),
            )
        )
    except sqlite3.OperationalError:
        return None
    return rows[0] if rows else None


def last_applied_sequence(
    connection: sqlite3.Connection | None, kind: str, release: str
) -> int | None:
    """Highest contiguously applied sequence for a kind/release pair."""
    if connection is None:
        return None
    try:
        row = connection.execute(
            "SELECT MAX(sequence) FROM ingest_files WHERE kind=? AND release=? AND status=?",
            (kind, release, APPLIED),
        ).fetchone()
    except sqlite3.OperationalError:
        return None
    return None if row is None or row[0] is None else int(row[0])


def applied_baseline_release(connection: sqlite3.Connection | None) -> str | None:
    """Release year of the newest applied baseline, if any."""
    if connection is None:
        return None
    try:
        row = connection.execute(
            "SELECT MAX(release) FROM ingest_files WHERE kind='baseline' AND status=?",
            (APPLIED,),
        ).fetchone()
    except sqlite3.OperationalError:
        return None
    return None if row is None or row[0] is None else str(row[0])


def file_history(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    return _rows(connection.execute("SELECT * FROM ingest_files ORDER BY id"))


def run_history(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    return _rows(connection.execute("SELECT * FROM ingest_runs ORDER BY id"))


def dangling_entries(connection: sqlite3.Connection) -> dict[str, int]:
    """Count journal rows a resumed run would consider unfinished."""
    unfinished_runs = connection.execute(
        "SELECT COUNT(*) FROM ingest_runs WHERE finished_at=''"
    ).fetchone()[0]
    unfinished_files = connection.execute(
        "SELECT COUNT(*) FROM ingest_files WHERE status=? AND finished_at=''",
        (APPLIED,),
    ).fetchone()[0]
    return {"unfinished_runs": unfinished_runs, "unfinished_files": unfinished_files}

"""Schema v3: external-content FTS5 and normalized provenance with safe migration.

Schema v3 preserves full read compatibility with v2 databases while cutting
on-disk footprint substantially for large corpora:
- ``docs_fts`` becomes an external-content FTS5 table backed by the
  ``docs_fts_content`` view over ``docs`` (eliminates duplicate title/abstract
  text storage inside FTS5 shadow tables).
- ``record_source_history`` is normalized into ``source_blobs`` (one row per
  unique source identity) plus ``record_source_events_v3`` (integer FK), while
  exposing a ``record_source_history`` SQLite VIEW with all 11 legacy columns.
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

from spark import integrity
from spark.provenance import is_schema_v3
from spark.snapshot_manager import SnapshotStore
from spark.update_coordinator import resolve_database

SCHEMA_VERSION_V3 = "3"

_V3_PROVENANCE_DDL = """
CREATE TABLE IF NOT EXISTS source_blobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_sha256 TEXT NOT NULL,
    source_file TEXT NOT NULL,
    source_kind TEXT NOT NULL,
    source_release TEXT NOT NULL,
    source_sequence INTEGER NOT NULL,
    source_size_bytes INTEGER NOT NULL,
    UNIQUE(
        source_sha256,
        source_file,
        source_kind,
        source_release,
        source_sequence,
        source_size_bytes
    )
);
CREATE TABLE IF NOT EXISTS record_source_events_v3 (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pmid TEXT NOT NULL,
    action TEXT NOT NULL CHECK(action IN ('upsert', 'delete')),
    content_sha256 TEXT NOT NULL DEFAULT '',
    source_id INTEGER NOT NULL REFERENCES source_blobs(id),
    recorded_at_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS record_source_events_v3_pmid
    ON record_source_events_v3(pmid, id);
CREATE INDEX IF NOT EXISTS record_source_events_v3_source
    ON record_source_events_v3(source_id);
"""

_HISTORY_VIEW_DDL = """
CREATE VIEW record_source_history AS
SELECT
    e.id AS id,
    e.pmid AS pmid,
    e.action AS action,
    e.content_sha256 AS content_sha256,
    b.source_file AS source_file,
    b.source_kind AS source_kind,
    b.source_release AS source_release,
    b.source_sequence AS source_sequence,
    b.source_sha256 AS source_sha256,
    b.source_size_bytes AS source_size_bytes,
    e.recorded_at_utc AS recorded_at_utc
FROM record_source_events_v3 AS e
JOIN source_blobs AS b ON b.id = e.source_id
"""

_FTS_VIEW_DDL = """
CREATE VIEW docs_fts_content AS
SELECT
    CAST(pmid AS INTEGER) AS rowid,
    pmid,
    title,
    abstract,
    mesh_json AS mesh
FROM docs
"""

_FTS_V3_DDL = """
CREATE VIRTUAL TABLE docs_fts USING fts5(
    pmid UNINDEXED,
    title,
    abstract,
    mesh,
    content='docs_fts_content',
    content_rowid='rowid'
)
"""


def _resolve_target_db(target: str | Path) -> Path:
    store_root = resolve_database(target)
    if store_root is None:
        path = Path(target)
        if not path.is_file():
            raise ValueError(f"database not found: {path}")
        return path
    active = SnapshotStore(store_root).active_path()
    if active is None:
        raise ValueError(f"snapshot store {store_root} has no active generation")
    return active


def _get_or_create_source_blob(
    connection: sqlite3.Connection,
    source_sha256: str,
    source_file: str,
    source_kind: str,
    source_release: str,
    source_sequence: int,
    source_size_bytes: int,
) -> int:
    connection.execute(
        """INSERT OR IGNORE INTO source_blobs(
               source_sha256, source_file, source_kind,
               source_release, source_sequence, source_size_bytes)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (
            source_sha256,
            source_file,
            source_kind,
            source_release,
            source_sequence,
            source_size_bytes,
        ),
    )
    row = connection.execute(
        """SELECT id FROM source_blobs
           WHERE source_sha256=? AND source_file=? AND source_kind=?
             AND source_release=? AND source_sequence=? AND source_size_bytes=?""",
        (
            source_sha256,
            source_file,
            source_kind,
            source_release,
            source_sequence,
            source_size_bytes,
        ),
    ).fetchone()
    assert row is not None
    return int(row[0])


def _table_type(connection: sqlite3.Connection, name: str) -> str | None:
    row = connection.execute(
        "SELECT type FROM sqlite_master WHERE name=?", (name,)
    ).fetchone()
    return str(row[0]) if row is not None else None


def migrate_to_v3(
    target: str | Path,
    *,
    vacuum: bool = True,
) -> dict[str, Any]:
    """Safely migrate a v2 SPARK database (or active snapshot) to Schema v3.

    Works exclusively on a sibling staging copy, verifies 100% lossless
    provenance view equivalence, FTS5 ``integrity-check`` and
    ``integrity.validate_snapshot()``, and atomically replaces the target only
    after every check passes. Re-running on an already-migrated v3 database is
    a safe no-op returning ``already_v3=True``.
    """
    db_path = _resolve_target_db(target)
    bytes_before = db_path.stat().st_size

    with closing(sqlite3.connect(db_path)) as probe:
        if is_schema_v3(probe):
            docs_count = probe.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
            blobs = probe.execute("SELECT COUNT(*) FROM source_blobs").fetchone()[0]
            events = probe.execute(
                "SELECT COUNT(*) FROM record_source_events_v3"
            ).fetchone()[0]
            return {
                "ok": True,
                "already_v3": True,
                "schema_version": SCHEMA_VERSION_V3,
                "path": str(db_path),
                "bytes_before": bytes_before,
                "bytes_after": bytes_before,
                "bytes_saved": 0,
                "savings_pct": 0.0,
                "docs_count": int(docs_count),
                "source_blobs_count": int(blobs),
                "events_migrated": int(events),
                "integrity_ok": True,
            }

    staging = db_path.with_name(f".{db_path.name}.v3-migrating.db")
    if staging.exists():
        staging.unlink()
    shutil.copy2(db_path, staging)

    try:
        with closing(sqlite3.connect(staging)) as connection:
            connection.execute("PRAGMA foreign_keys=ON")
            core = {
                str(r[0])
                for r in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' "
                    "AND name IN ('docs', 'docs_fts')"
                ).fetchall()
            }
            if len(core) < 2:
                raise ValueError(
                    f"database is missing core SPARK tables (docs / docs_fts): {db_path}"
                )
            # Ensure spark_meta exists for schema_version marker
            connection.execute(
                "CREATE TABLE IF NOT EXISTS spark_meta ("
                "key TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )

            # Capture exact pre-migration provenance rows (if table exists)
            history_kind = _table_type(connection, "record_source_history")
            old_history: list[tuple[Any, ...]] = []
            if history_kind == "table":
                old_history = connection.execute(
                    """SELECT id, pmid, action, content_sha256, source_file,
                              source_kind, source_release, source_sequence,
                              source_sha256, source_size_bytes, recorded_at_utc
                       FROM record_source_history ORDER BY id"""
                ).fetchall()

            with connection:
                # 1. Normalize record_source_history -> source_blobs + events + VIEW
                connection.executescript(_V3_PROVENANCE_DDL)
                blob_cache: dict[tuple[Any, ...], int] = {}
                for row in old_history:
                    (
                        ev_id, pmid, action, content_sha,
                        src_file, src_kind, src_rel, src_seq,
                        src_sha, src_size, recorded_at,
                    ) = row
                    key = (src_sha, src_file, src_kind, src_rel, int(src_seq), int(src_size))
                    blob_id = blob_cache.get(key)
                    if blob_id is None:
                        blob_id = _get_or_create_source_blob(connection, *key)
                        blob_cache[key] = blob_id
                    connection.execute(
                        """INSERT INTO record_source_events_v3(
                               id, pmid, action, content_sha256, source_id, recorded_at_utc)
                           VALUES (?, ?, ?, ?, ?, ?)""",
                        (int(ev_id), str(pmid), str(action), str(content_sha),
                         blob_id, str(recorded_at)),
                    )
                if history_kind == "table":
                    connection.execute("DROP TABLE record_source_history")
                elif history_kind == "view":
                    connection.execute("DROP VIEW record_source_history")
                connection.execute(_HISTORY_VIEW_DDL)

                # Verify 100% lossless round-trip through compatibility VIEW
                new_history = connection.execute(
                    """SELECT id, pmid, action, content_sha256, source_file,
                              source_kind, source_release, source_sequence,
                              source_sha256, source_size_bytes, recorded_at_utc
                       FROM record_source_history ORDER BY id"""
                ).fetchall()
                if new_history != old_history:
                    raise RuntimeError(
                        "record_source_history VIEW verification failed after normalization"
                    )

                # 2. Rebuild docs_fts as external-content FTS5 backed by docs_fts_content VIEW
                connection.execute("DROP TABLE docs_fts")
                if _table_type(connection, "docs_fts_content") == "view":
                    connection.execute("DROP VIEW docs_fts_content")
                connection.execute(_FTS_VIEW_DDL)
                connection.execute(_FTS_V3_DDL)

                doc_rows = connection.execute(
                    "SELECT pmid, title, abstract, mesh_json FROM docs ORDER BY pmid"
                ).fetchall()
                for pmid, title, abstract, mesh_json in doc_rows:
                    rowid = int(pmid)
                    # Validate mesh_json is well-formed JSON before indexing
                    json.loads(mesh_json)
                    connection.execute(
                        "INSERT INTO docs_fts(rowid, pmid, title, abstract, mesh) "
                        "VALUES (?, ?, ?, ?, ?)",
                        (rowid, str(pmid), str(title), str(abstract), str(mesh_json)),
                    )

                # 3. Record schema v3 marker & run FTS5 internal integrity check
                connection.execute(
                    "INSERT INTO spark_meta(key, value) VALUES('schema_version', ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (SCHEMA_VERSION_V3,),
                )
                connection.execute(
                    "INSERT INTO spark_meta(key, value) VALUES('fts_rowid_is_pmid', '1') "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value"
                )
                connection.execute(
                    "INSERT INTO docs_fts(docs_fts) VALUES('integrity-check')"
                )

            if vacuum:
                connection.execute("VACUUM")

            source_blobs_count = connection.execute(
                "SELECT COUNT(*) FROM source_blobs"
            ).fetchone()[0]

        with closing(sqlite3.connect(staging)) as probe:
            has_journal = (
                probe.execute(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' "
                    "AND name IN ('ingest_runs', 'ingest_files')"
                ).fetchone()[0]
                == 2
            )
        gate = integrity.validate_snapshot(staging)
        failing = [
            c.name
            for c in gate.checks
            if not c.ok and not (c.name == "journal_clean" and not has_journal)
        ]
        if failing:
            raise RuntimeError(f"v3 migration failed integrity gate: {', '.join(failing)}")

        os.replace(staging, db_path)
        for suffix in ("-wal", "-shm"):
            sidecar = Path(f"{db_path}{suffix}")
            if sidecar.exists():
                sidecar.unlink()
    except Exception:
        if staging.exists():
            staging.unlink()
        raise

    bytes_after = db_path.stat().st_size
    bytes_saved = bytes_before - bytes_after
    savings_pct = round((bytes_saved / bytes_before) * 100.0, 2) if bytes_before > 0 else 0.0
    return {
        "ok": True,
        "already_v3": False,
        "schema_version": SCHEMA_VERSION_V3,
        "path": str(db_path),
        "bytes_before": bytes_before,
        "bytes_after": bytes_after,
        "bytes_saved": bytes_saved,
        "savings_pct": savings_pct,
        "docs_count": len(doc_rows),
        "source_blobs_count": int(source_blobs_count),
        "events_migrated": len(old_history),
        "integrity_ok": True,
    }

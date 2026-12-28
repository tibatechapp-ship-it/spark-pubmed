"""Schema v3: external-content FTS5 and normalized provenance with safe migration.

Schema v3 preserves full read compatibility with v2 databases while cutting
on-disk footprint substantially for large corpora:
- ``docs_fts`` becomes an external-content FTS5 table backed by the
  ``docs_fts_content`` view over ``docs`` (eliminates duplicate title/abstract
  text storage inside FTS5 shadow tables).
- ``record_source_history`` is normalized into ``source_blobs`` (one row per
  unique source identity) plus ``record_source_events_v3`` (integer FK), while
  exposing a ``record_source_history`` SQLite VIEW with all 11 legacy columns.

The migration's exclusion contract requires POSIX advisory locks (``fcntl``).
On a platform without ``fcntl`` the migration **refuses to run** with a
``RuntimeError`` instead of silently staging and replacing a database another
process may be writing; it does not fall back to the coordinator's degraded
no-op lock mode.
"""
from __future__ import annotations

import contextlib
import json
import os
import sqlite3
import time
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path
from typing import Any

try:  # POSIX advisory locking; absence means the migration refuses to run.
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX platforms
    fcntl = None  # type: ignore[assignment]

from spark import integrity
from spark.provenance import is_schema_v3
from spark.snapshot_manager import SnapshotStore
from spark.update_coordinator import resolve_database

SCHEMA_VERSION_V3 = "3"
# Seconds migrate_to_v3 waits for the snapshot store (or standalone sibling)
# lock before failing with TimeoutError (P1 hardening): the migration must
# never stage, replace or delete WAL sidecars of a database another process
# may be writing at the same time.
MIGRATION_LOCK_TIMEOUT_SECONDS = 60.0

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


@contextlib.contextmanager
def _exclusive_file_lock(lock_path: Path, timeout: float) -> Iterator[None]:
    """Hold an exclusive advisory flock on ``lock_path`` with a bounded wait.

    Used for standalone (non-store) databases that have no snapshot store
    lock. The lock file itself is intentionally left in place after release:
    unlinking it races with waiters that already opened the inode. Requires
    ``fcntl``; callers must have passed :func:`_require_lock_support` first.
    """
    assert fcntl is not None, "callers must check _require_lock_support() first"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = lock_path.open("a+")
    try:
        deadline = time.monotonic() + max(timeout, 0.0)
        while True:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"migration lock not acquired within {max(timeout, 0.0)}s: "
                        f"{lock_path}"
                    ) from None
                time.sleep(0.02)
        yield
    finally:
        handle.close()


def _require_lock_support() -> None:
    """Refuse the migration when no exclusive-lock primitive is available.

    The whole resolve-stage-replace sequence is only safe under exclusion; a
    platform without ``fcntl`` gets a clear ``RuntimeError`` instead of a
    silently unprotected migration (PR review 2026-12-28).
    """
    if fcntl is None:  # pragma: no cover - only on platforms without fcntl
        raise RuntimeError(
            "migrate_to_v3 refuses to run without an exclusive advisory lock: "
            "fcntl is unavailable on this platform, and an unprotected "
            "migration could replace a database another process is writing"
        )


def migrate_to_v3(
    target: str | Path,
    *,
    vacuum: bool = True,
    lock_timeout: float = MIGRATION_LOCK_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    """Safely migrate a v2 SPARK database (or active snapshot) to Schema v3.

    Works exclusively on a sibling staging copy, verifies 100% lossless
    provenance view equivalence, FTS5 ``integrity-check`` and
    ``integrity.validate_snapshot()``, and atomically replaces the target only
    after every check passes. Re-running on an already-migrated v3 database is
    a safe no-op returning ``already_v3=True``.

    Concurrency contract (P1 hardening): the whole resolve-stage-replace
    sequence runs under an exclusive lock. For a snapshot store target that is
    the store ``ingest.lock`` shared with the coordinated writer and rollback;
    the active generation is resolved *after* acquisition so a promotion can
    never shift the target mid-flight. For a standalone database file a
    sibling ``.<name>.v3-migrate.lock`` is used. Acquisition is bounded by
    ``lock_timeout`` seconds; on timeout the active database is left untouched
    and ``TimeoutError`` names the contended lock. Uncoordinated writers that
    bypass the store lock are outside this exclusion contract, as they are for
    every other coordinated operation. On platforms without ``fcntl`` the
    migration refuses to run (``RuntimeError``) rather than proceeding
    unprotected.
    """
    _require_lock_support()
    store_root = resolve_database(target)
    if store_root is not None:
        store = SnapshotStore(store_root)
        with store.locked(timeout=lock_timeout):
            db_path = store.active_path()
            if db_path is None:
                raise ValueError(
                    f"snapshot store {store_root} has no active generation"
                )
            return _migrate_database(
                db_path, vacuum=vacuum, lock_timeout=lock_timeout
            )
    path = Path(target)
    if not path.is_file():
        raise ValueError(f"database not found: {path}")
    lock_path = path.parent / f".{path.name}.v3-migrate.lock"
    with _exclusive_file_lock(lock_path, lock_timeout):
        return _migrate_database(
            path, vacuum=vacuum, lock_timeout=lock_timeout
        )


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


def _checkpoint_into_main_file(
    db_path: Path, timeout_seconds: float
) -> None:
    """Truncate-checkpoint the WAL into ``db_path`` or fail closed.

    ``PRAGMA wal_checkpoint(TRUNCATE)`` returns ``(busy, log_frames,
    checkpointed_frames)``. A non-zero ``busy`` value — or any mismatch
    between the logged and checkpointed frame counts — means committed
    transactions are still parked in the ``-wal`` sidecar (an active reader
    transaction, for example), so the main file alone is not a complete
    snapshot and a staging copy built from it would silently lose data.
    This function refuses in that case instead of proceeding.

    A bounded ``busy_timeout`` lets SQLite wait briefly for a transient
    reader before failing with ``TimeoutError`` that names the database and
    the frames still pending.
    """
    with closing(sqlite3.connect(db_path)) as pre:
        pre.execute(
            f"PRAGMA busy_timeout={int(max(timeout_seconds, 0.0) * 1000)}"
        )
        try:
            busy, log_frames, checkpointed_frames = pre.execute(
                "PRAGMA wal_checkpoint(TRUNCATE)"
            ).fetchone()
        except sqlite3.OperationalError as exc:
            raise TimeoutError(
                f"v3 migration could not checkpoint the WAL of {db_path} "
                f"within {timeout_seconds}s: {exc}. An active reader or "
                "writer holds the database; close it and retry."
            ) from exc
        finally:
            pre.execute("PRAGMA busy_timeout=0")
        if busy or (log_frames != checkpointed_frames):
            raise TimeoutError(
                "v3 migration refused to stage an incomplete snapshot of "
                f"{db_path}: wal_checkpoint(TRUNCATE) left "
                f"{log_frames - checkpointed_frames} of {log_frames} WAL "
                "frames uncheckpointed, which means an active connection "
                "holds committed transactions. Close readers and retry."
            )


def _stage_snapshot_copy(db_path: Path, staging: Path) -> None:
    """Create a consistent staging snapshot via the SQLite backup API.

    The backup API produces a fully consistent copy including WAL content
    visible to the reading connection, unlike a raw ``shutil.copy2`` of the
    main file. It also runs inside a read snapshot, so a racing writer
    cannot yield a torn copy.
    """
    with closing(sqlite3.connect(db_path)) as source, closing(
        sqlite3.connect(staging)
    ) as target:
        source.backup(target)
    # The backup API writes a standalone rollback-journal database; any
    # sidecar left over from a previous interrupted attempt must not survive.
    for suffix in ("-wal", "-shm"):
        sidecar = staging.with_name(staging.name + suffix)
        if sidecar.exists():
            sidecar.unlink()


def _migrate_database(
    db_path: Path, *, vacuum: bool, lock_timeout: float
) -> dict[str, Any]:
    """Perform the staged v3 migration; the caller holds the exclusive lock."""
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
    # Committed transactions parked in a WAL sidecar must land in the main
    # file before any copy is taken; a raw copy of the main file alone would
    # silently migrate an older dataset. The checkpoint verifies its own
    # result and refuses when an active connection keeps frames pending, so
    # the migration never stages an incomplete snapshot (P0 hardening).
    _checkpoint_into_main_file(db_path, timeout_seconds=lock_timeout)
    _stage_snapshot_copy(db_path, staging)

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

        # The replace is atomic, but it must happen while the source has no
        # data still parked in its WAL: the verified checkpoint guarantees
        # every reader-visible transaction lives in the main file. Only the
        # ``-wal`` sidecar can hold committed frames; a non-empty ``-shm``
        # is a shared-memory index rebuilt on open and is not data. If a
        # WAL with pending frames reappeared (an external writer raced the
        # exclusive lock contract), refuse rather than dropping it.
        pending_wal = Path(f"{db_path}-wal")
        if pending_wal.exists() and pending_wal.stat().st_size > 0:
            raise RuntimeError(
                f"v3 migration refused to replace {db_path}: the "
                f"{pending_wal.name} sidecar reappeared with "
                f"{pending_wal.stat().st_size} bytes of pending data"
            )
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

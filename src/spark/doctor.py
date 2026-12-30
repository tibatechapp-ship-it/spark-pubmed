"""Read-only operational diagnostics for SPARK indexes and environments."""
from __future__ import annotations

import importlib.util
import platform
import sqlite3
import sys
from contextlib import closing
from pathlib import Path
from typing import Any
from xml.parsers import expat

from spark import __version__, ingest_journal, integrity
from spark.provenance import is_schema_v3, read_only_uri
from spark.snapshot_manager import SnapshotStore
from spark.update_coordinator import resolve_database

_OPTIONAL_EXTRAS = (
    ("mcp", "mcp"),
    ("eval", "ir_measures"),
    ("semantic", "sentence_transformers"),
    ("vector", "faiss"),
    ("tantivy", "tantivy"),
)


def _probe_environment() -> dict[str, Any]:
    extras = {
        name: importlib.util.find_spec(module) is not None
        for name, module in _OPTIONAL_EXTRAS
    }
    return {
        "spark_version": __version__,
        "python_version": platform.python_version(),
        "python_supported": sys.version_info >= (3, 12),
        "sqlite_version": sqlite3.sqlite_version,
        "expat_version": expat.EXPAT_VERSION,
        "optional_extras": extras,
    }


_COUNTABLE_TABLES = frozenset(
    {
        "docs",
        "docs_fts",
        "docs_meta",
        "docs_fts_ar",
        "docs_notices",
        "deletion_ledger",
        "rejected_records",
        "mesh_terms",
        "source_blobs",
        "record_source_events_v3",
        "record_source_history",
        "ingest_runs",
        "ingest_files",
    }
)


def _safe_count(connection: sqlite3.Connection, tables: set[str], table: str) -> int | None:
    if table not in _COUNTABLE_TABLES or table not in tables:
        return None
    row = connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
    return int(row[0]) if row is not None else 0


def run_doctor(
    target: str | Path | None = None,
    *,
    verify_integrity: bool = False,
) -> dict[str, Any]:
    """Inspect runtime capabilities and optionally validate a DB or store.

    Always read-only: never creates or mutates databases or snapshot stores.
    Returns ``ok=True`` when all applicable checks pass.
    """
    env = _probe_environment()
    issues: list[str] = []
    warnings: list[str] = []
    if not env["python_supported"]:
        warnings.append(
            f"Python {env['python_version']} is below declared requires-python >= 3.12"
        )

    report: dict[str, Any] = {
        "ok": True,
        "environment": env,
        "database": None,
        "issues": issues,
        "warnings": warnings,
    }
    if target is None:
        return report

    raw_target = Path(target)
    store_root = resolve_database(raw_target)
    active_generation: str | None = None
    if store_root is not None:
        store = SnapshotStore(store_root)
        active_generation = store.active_generation()
        db_path = store.active_path()
        if db_path is None:
            issues.append(f"snapshot store {store_root} has no active generation")
            report["ok"] = False
            report["database"] = {
                "path": str(store_root),
                "is_snapshot_store": True,
                "active_generation": None,
            }
            return report
    else:
        db_path = raw_target
        if not db_path.is_file():
            issues.append(f"database not found: {db_path}")
            report["ok"] = False
            report["database"] = {
                "path": str(db_path),
                "is_snapshot_store": False,
                "exists": False,
            }
            return report

    with closing(sqlite3.connect(read_only_uri(db_path), uri=True)) as connection:
        tables = {
            str(row[0])
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        meta: dict[str, str] = {}
        if "spark_meta" in tables:
            meta = {
                str(k): str(v)
                for k, v in connection.execute("SELECT key, value FROM spark_meta").fetchall()
            }
        counts = {
            "docs": _safe_count(connection, tables, "docs"),
            "docs_meta": _safe_count(connection, tables, "docs_meta"),
            "docs_fts_ar": _safe_count(connection, tables, "docs_fts_ar"),
            "deletion_ledger": _safe_count(connection, tables, "deletion_ledger"),
            "rejected_records": _safe_count(connection, tables, "rejected_records"),
            "mesh_terms": _safe_count(connection, tables, "mesh_terms"),
            "source_blobs": _safe_count(connection, tables, "source_blobs"),
            "record_source_events_v3": _safe_count(
                connection, tables, "record_source_events_v3"
            ),
        }
        v3 = is_schema_v3(connection)
        fts_sql_row = connection.execute(
            "SELECT sql FROM sqlite_master WHERE name='docs_fts'"
        ).fetchone()
        external_fts = (
            fts_sql_row is not None
            and "docs_fts_content" in str(fts_sql_row[0] or "")
        )
        journal: dict[str, Any] | None = None
        if "ingest_runs" in tables and "ingest_files" in tables:
            dangling = ingest_journal.dangling_entries(connection)
            last_baseline = ingest_journal.applied_baseline_release(connection)
            journal = {
                "schema_version": connection.execute("PRAGMA user_version").fetchone()[0],
                "unfinished_runs": dangling["unfinished_runs"],
                "unfinished_files": dangling["unfinished_files"],
                "last_baseline_release": last_baseline,
            }
            if dangling["unfinished_runs"] or dangling["unfinished_files"]:
                issues.append(
                    "journal contains unfinished entries "
                    f"(runs={dangling['unfinished_runs']}, files={dangling['unfinished_files']})"
                )
        if "docs" not in tables or "docs_fts" not in tables:
            issues.append("missing core schema tables (docs / docs_fts)")
        if "docs_meta" not in tables:
            warnings.append("legacy database without docs_meta bibliographic filter table")
        if "docs_fts_ar" not in tables:
            warnings.append("legacy database without docs_fts_ar Arabic shadow index")

        integrity_result: dict[str, Any] | None = None
        if verify_integrity:
            checked = integrity.validate_snapshot(db_path)
            integrity_result = {
                "ok": checked.ok,
                "checks": [
                    {"name": c.name, "ok": c.ok, "detail": c.detail}
                    for c in checked.checks
                ],
            }
            if not checked.ok:
                failed = [c.name for c in checked.checks if not c.ok]
                issues.append(f"integrity validation failed: {', '.join(failed)}")

    report["database"] = {
        "path": str(db_path),
        "is_snapshot_store": store_root is not None,
        "active_generation": active_generation,
        "size_bytes": db_path.stat().st_size,
        "schema_version": "3" if v3 else "2",
        "external_content_fts": external_fts,
        "spark_meta": meta,
        "counts": counts,
        "journal": journal,
        "integrity": integrity_result,
    }
    report["ok"] = not issues
    return report

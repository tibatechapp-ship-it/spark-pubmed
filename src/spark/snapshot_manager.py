"""Staged snapshots with atomic promotion and rollback.

The store keeps one directory per generation under ``snapshots/`` and a
``current`` pointer naming the active generation. All coordinated writes
target a staging copy; promotion renames the staging directory into place
and swaps the pointer with a single atomic rename, and only after the
validation gate has passed. Older generations are retained for rollback,
so a failed or interrupted promotion always leaves the last good snapshot
active: a crash between the directory rename and the pointer write wastes
a generation number but never exposes partial data.
"""
from __future__ import annotations

import contextlib
import os
import shutil
from collections.abc import Iterator
from pathlib import Path

try:  # POSIX process-wide exclusion; degraded fallback keeps imports portable
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None

from spark.ingest_journal import utcnow_iso
from spark.integrity import ValidationReport

SNAPSHOT_FILENAME = "spark.sqlite3"
POINTER_NAME = "current"
GENERATION_DIGITS = 6
DEFAULT_RETAIN = 2


class SnapshotStore:
    """Filesystem layout and atomic activation for snapshot generations."""

    def __init__(self, root: str | Path, retain: int = DEFAULT_RETAIN) -> None:
        if retain < 1:
            raise ValueError("retain must be at least 1")
        self.root = Path(root)
        self.retain = retain
        self.snapshots_dir = self.root / "snapshots"
        self.staging_dir = self.root / "staging"
        self.quarantine_dir = self.root / "quarantine"
        self.pointer_path = self.root / POINTER_NAME
        self.lock_path = self.root / "ingest.lock"

    # ------------------------------------------------------------------ state
    def generation_dir(self, generation: str) -> Path:
        return self.snapshots_dir / f"gen-{generation}"

    def active_generation(self) -> str | None:
        if not self.pointer_path.exists():
            return None
        generation = self.pointer_path.read_text(encoding="utf-8").strip()
        if not generation:
            raise RuntimeError(f"empty active pointer at {self.pointer_path}")
        if not self.generation_dir(generation).is_dir():
            raise RuntimeError(f"active pointer names missing generation {generation}")
        return generation

    def active_path(self) -> Path | None:
        generation = self.active_generation()
        return None if generation is None else self.generation_dir(generation) / SNAPSHOT_FILENAME

    def staging_database(self) -> Path:
        return self.staging_dir / SNAPSHOT_FILENAME

    # ---------------------------------------------------------------- staging
    def prepare_staging(self, mode: str) -> Path:
        """Create an empty staging slot, seeding it from active when incremental."""
        if mode not in ("fresh", "incremental"):
            raise ValueError("mode must be 'fresh' or 'incremental'")
        self.root.mkdir(parents=True, exist_ok=True)
        self.discard_staging()
        self.staging_dir.mkdir(parents=True)
        target = self.staging_database()
        if mode == "incremental":
            active = self.active_path()
            if active is None:
                raise RuntimeError("incremental mode requires an active snapshot")
            shutil.copyfile(active, target)
        else:
            target.touch()
        return target

    def discard_staging(self) -> None:
        if self.staging_dir.exists():
            shutil.rmtree(self.staging_dir)

    def quarantine(self, source: Path, sha256: str, reason: str) -> Path:
        """Park an unusable file outside the ingestion path with a reason note."""
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        target = self.quarantine_dir / f"{sha256[:12]}-{source.name}"
        shutil.copyfile(source, target)
        sidecar = target.with_name(target.name + ".rejected.txt")
        sidecar.write_text(f"{utcnow_iso()} {reason}\n", encoding="utf-8")
        return target

    # -------------------------------------------------------------- promotion
    def promote(self, report: ValidationReport) -> str:
        """Atomically activate the validated staging snapshot."""
        if not report.ok:
            failed = ", ".join(check.name for check in report.failures)
            raise RuntimeError(f"promotion refused, validation failed: {failed}")
        database = self.staging_database()
        if not database.is_file():
            raise RuntimeError("staging snapshot is missing")
        self.snapshots_dir.mkdir(parents=True, exist_ok=True)
        generation = self._next_generation()
        _fsync_path(database)
        os.replace(self.staging_dir, self.generation_dir(generation))
        _fsync_path(self.snapshots_dir)
        self._activate(generation)
        self._collect_generations()
        return generation

    def rollback(self) -> str:
        """Re-activate the newest retained generation behind the current one."""
        current = self.active_generation()
        if current is None:
            raise RuntimeError("no active snapshot to roll back from")
        retained = [
            path
            for path in sorted(self.snapshots_dir.glob("gen-*"))
            if path.name != f"gen-{current}"
        ]
        if not retained:
            raise RuntimeError("no retained generation to roll back to")
        previous = retained[-1].name.split("-", 1)[1]
        self._activate(previous)
        return previous

    # ---------------------------------------------------------------- internal
    def _activate(self, generation: str) -> None:
        temporary = self.root / f"{POINTER_NAME}.tmp"
        temporary.write_text(generation + "\n", encoding="utf-8")
        _fsync_path(temporary)
        os.replace(temporary, self.pointer_path)
        _fsync_path(self.root)

    def _next_generation(self) -> str:
        numbers: list[int] = []
        if self.snapshots_dir.exists():
            for path in self.snapshots_dir.glob("gen-*"):
                suffix = path.name.split("-", 1)[-1]
                if path.is_dir() and suffix.isdigit():
                    numbers.append(int(suffix))
        number = (max(numbers) + 1) if numbers else 1
        return f"{number:0{GENERATION_DIGITS}d}"

    def _collect_generations(self) -> None:
        generations = sorted(self.snapshots_dir.glob("gen-*"))
        surplus = len(generations) - self.retain
        for stale in generations[:surplus] if surplus > 0 else []:
            shutil.rmtree(stale, ignore_errors=True)

    # ------------------------------------------------------------------- lock
    @contextlib.contextmanager
    def locked(self) -> Iterator[None]:
        """Serialize coordinated runs on this store across processes."""
        self.root.mkdir(parents=True, exist_ok=True)
        handle = self.lock_path.open("a+")
        try:
            if fcntl is not None:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            yield
        finally:
            handle.close()


def _fsync_path(path: Path) -> None:
    flags = os.O_RDONLY
    if path.is_dir() and hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    descriptor = os.open(path, flags)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)

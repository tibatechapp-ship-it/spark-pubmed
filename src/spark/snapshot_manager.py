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
import json
import os
import shutil
import sqlite3
import time
from collections.abc import Callable, Iterator
from pathlib import Path

try:  # POSIX process-wide exclusion; degraded fallback keeps imports portable
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None

from spark.ingest_journal import utcnow_iso
from spark.integrity import ValidationReport, validate_snapshot

SNAPSHOT_FILENAME = "spark.sqlite3"
POINTER_NAME = "current"
HISTORY_NAME = "activation_history.jsonl"
GENERATION_DIGITS = 6
DEFAULT_RETAIN = 2
# G-065: a rollback must not wait forever for a lock held by a wedged
# process; the bounded acquisition raises TimeoutError instead.
ROLLBACK_LOCK_TIMEOUT_SECONDS = 30.0
# G-076: page batch for the Backup-API staging seed (bounded batches keep
# the transfer observable and let the progress callback run between them).
BACKUP_PAGE_BATCH = 4096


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
        self.history_path = self.root / HISTORY_NAME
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
    def prepare_staging(
        self, mode: str, progress: Callable[[int, int], None] | None = None
    ) -> Path:
        """Create an empty staging slot, seeding it from active when incremental.

        The incremental seed goes through the SQLite Backup API (G-076 /
        AC-3.2): a page-wise transfer that reads a consistent snapshot of the
        source even while writers are active, instead of a blind byte copy of
        a live file. ``progress(copied_pages, total_pages)`` is invoked once
        per page batch when given, so long seeds stay observable.
        """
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
            source = sqlite3.connect(f"file:{active}?mode=ro", uri=True)
            replica = sqlite3.connect(target)
            try:
                total_pages = source.execute("PRAGMA page_count").fetchone()[0]
                while True:
                    more = source.backup(replica, pages=BACKUP_PAGE_BATCH)
                    if progress is not None:
                        copied = replica.execute("PRAGMA page_count").fetchone()[0]
                        progress(min(copied, total_pages), total_pages)
                    if not more:
                        break
            finally:
                replica.close()
                source.close()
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
        self._activate(generation, operation="promote")
        self._collect_generations()
        return generation

    def rollback(self) -> str:
        """Re-activate the last good retained generation, under the store lock.

        The target is the newest retained generation that is neither the
        active one nor a generation abandoned by an earlier rollback (the
        retired set is derived from the activation history), so repeated
        rollbacks walk backwards instead of oscillating between two
        generations. Without usable history the behaviour falls back to the
        newest retained generation behind the current one. The store lock
        prevents a concurrent promotion from collecting the generation while
        it is being re-activated; callers that already hold the lock must not
        call this method. The lock acquisition is bounded
        (``ROLLBACK_LOCK_TIMEOUT_SECONDS``) and raises ``TimeoutError``
        rather than blocking forever behind a wedged process, and the target
        generation must pass the integrity gate before the pointer moves —
        a corrupt rollback target is refused, never activated.
        """
        with self.locked(timeout=ROLLBACK_LOCK_TIMEOUT_SECONDS):
            current = self.active_generation()
            if current is None:
                raise RuntimeError("no active snapshot to roll back from")
            retired = self._retired_generations()
            candidates = [
                path
                for path in sorted(self.snapshots_dir.glob("gen-*"))
                if path.name != f"gen-{current}"
                and path.name.split("-", 1)[1] not in retired
            ]
            if not candidates:
                raise RuntimeError(
                    "no retained generation to roll back to"
                    + (f"; retired: {sorted(retired)}" if retired else "")
                )
            previous = candidates[-1].name.split("-", 1)[1]
            target_database = candidates[-1] / SNAPSHOT_FILENAME
            if not target_database.is_file():
                raise RuntimeError(
                    f"rollback refused: target generation gen-{previous} has no "
                    "snapshot database"
                )
            # G-065: the pointer must never land on a corrupt file. Historical
            # generations predate later schema evolutions, so the target is
            # checked for structural soundness (SQLite integrity), not the
            # full current audit gate.
            integrity = validate_snapshot(target_database)
            sqlite_check = next(
                check
                for check in integrity.checks
                if check.name == "sqlite_integrity"
            )
            if not sqlite_check.ok:
                raise RuntimeError(
                    f"rollback refused: target generation gen-{previous} failed "
                    f"the SQLite integrity check ({sqlite_check.detail})"
                )
            self._activate(previous, operation="rollback")
            return previous

    # ---------------------------------------------------------------- internal
    def _activate(self, generation: str, *, operation: str) -> None:
        previous = None
        try:
            previous = self.active_generation()
        except RuntimeError:
            previous = None
        temporary = self.root / f"{POINTER_NAME}.tmp"
        temporary.write_text(generation + "\n", encoding="utf-8")
        _fsync_path(temporary)
        os.replace(temporary, self.pointer_path)
        _fsync_path(self.root)
        self._record_activation(generation, operation, previous)

    def _record_activation(self, generation: str, operation: str, previous: str | None) -> None:
        entry = json.dumps(
            {
                "utc": utcnow_iso(),
                "operation": operation,
                "generation": generation,
                "previous": previous,
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        with self.history_path.open("a", encoding="utf-8") as stream:
            stream.write(entry + "\n")
            stream.flush()
            os.fsync(stream.fileno())

    def activation_history(self) -> list[dict[str, str]]:
        """Return the recorded activation events in append order.

        A truncated or corrupt history line fails closed instead of letting a
        rollback guess which generation was active before.
        """
        if not self.history_path.is_file():
            return []
        entries: list[dict[str, str]] = []
        for line in self.history_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                entries.append(json.loads(line))
            except json.JSONDecodeError:
                raise RuntimeError(
                    f"corrupt activation history at {self.history_path}"
                ) from None
        return entries

    def _retired_generations(self) -> set[str]:
        """Generations abandoned by an earlier rollback, per the history log."""
        return {
            str(entry["previous"])
            for entry in self.activation_history()
            if entry.get("operation") == "rollback" and entry.get("previous")
        }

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
        """Retain the newest ``retain`` generations, always sparing the active one.

        After a rollback the pointer names an old generation, so the naive
        "delete the oldest surplus" rule would target the active generation.
        The active generation is therefore exempt unconditionally, the
        remaining ``retain - 1`` slots go to the newest others (retired ones
        included), and anything else is removed. The explicit raise below is
        a defensive last line that should be unreachable.
        """
        generations = sorted(self.snapshots_dir.glob("gen-*"))
        if len(generations) <= self.retain:
            return
        try:
            active = self.active_generation()
        except RuntimeError:
            active = None
        active_name = f"gen-{active}" if active is not None else None
        others = [path for path in generations if path.name != active_name]
        keep = self.retain - (1 if active_name else 0)
        survivors = {path.name for path in others[-keep:]} if keep > 0 else set()
        if active_name is not None:
            survivors.add(active_name)
        for stale in generations:
            if stale.name in survivors:
                continue
            if active_name is not None and stale.name == active_name:
                raise RuntimeError(
                    f"generation cleanup refused to delete the active generation gen-{active}"
                )
            shutil.rmtree(stale, ignore_errors=True)

    # ------------------------------------------------------------------- lock
    @contextlib.contextmanager
    def locked(self, timeout: float | None = None) -> Iterator[None]:
        """Serialize coordinated runs on this store across processes.

        With ``timeout`` (seconds) the exclusive acquisition is bounded:
        acquisition is retried until the deadline and ``TimeoutError`` is
        raised instead of blocking indefinitely. Without ``timeout`` the
        acquisition blocks, as before.
        """
        self.root.mkdir(parents=True, exist_ok=True)
        handle = self.lock_path.open("a+")
        try:
            if fcntl is not None:
                if timeout is None:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                else:
                    deadline = time.monotonic() + timeout
                    while True:
                        try:
                            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                            break
                        except BlockingIOError:
                            if time.monotonic() >= deadline:
                                raise TimeoutError(
                                    f"could not acquire the store lock within "
                                    f"{timeout}s"
                                ) from None
                            time.sleep(0.05)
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

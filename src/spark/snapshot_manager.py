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
import warnings
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import IO

try:  # POSIX process-wide exclusion; degraded fallback keeps imports portable
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None  # type: ignore[assignment]

from spark.ingest_journal import utcnow_iso
from spark.integrity import ValidationReport
from spark.provenance import read_only_uri

SNAPSHOT_FILENAME = "spark.sqlite3"
POINTER_NAME = "current"
HISTORY_NAME = "activation_history.jsonl"
GENERATION_DIGITS = 6
DEFAULT_RETAIN = 2
# Seconds a rollback waits for the store lock before failing with TimeoutError
# (G-065): a bounded wait surfaces a stuck holder instead of hanging forever.
ROLLBACK_LOCK_TIMEOUT_SECONDS = 10.0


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

        Incremental seeding goes through the SQLite Backup API instead of a
        byte copy: pages are copied consistently even when the active snapshot
        runs a WAL journal, and ``progress`` receives ``(copied, total)`` page
        counts after every step so operators can observe the seed (G-076).
        """
        if mode not in ("fresh", "incremental"):
            raise ValueError("mode must be 'fresh' or 'incremental'")
        if progress is not None and mode != "incremental":
            raise ValueError("progress requires incremental mode")
        self.root.mkdir(parents=True, exist_ok=True)
        self.discard_staging()
        self.staging_dir.mkdir(parents=True)
        target = self.staging_database()
        if mode == "incremental":
            active = self.active_path()
            if active is None:
                raise RuntimeError("incremental mode requires an active snapshot")
            self._seed_staging_backup(active, target, progress)
        else:
            target.touch()
        return target

    def _seed_staging_backup(
        self,
        active: Path,
        target: Path,
        progress: Callable[[int, int], None] | None,
    ) -> None:
        """Seed the staging database through the SQLite Backup API."""
        source = sqlite3.connect(read_only_uri(active), uri=True)
        try:
            destination = sqlite3.connect(target)
            try:
                def _step(status: int, remaining: int, total: int) -> None:
                    if progress is not None:
                        progress(total - remaining, total)

                source.backup(destination, pages=256, progress=_step)
            finally:
                destination.close()
        finally:
            source.close()
        _fsync_path(target)

    def discard_staging(self) -> None:
        if self.staging_dir.exists():
            shutil.rmtree(self.staging_dir)

    def quarantine(self, source: Path, sha256: str, reason: str) -> Path:
        """Park an unusable file outside the ingestion path with a reason note."""
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        prefix = sha256[:12]
        target = self.quarantine_dir / f"{prefix}-{source.name}"
        attempt = 1
        while target.exists() or target.with_name(target.name + ".rejected.txt").exists():
            attempt += 1
            target = self.quarantine_dir / f"{prefix}-{attempt}-{source.name}"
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

        The lock acquisition is bounded by ``ROLLBACK_LOCK_TIMEOUT_SECONDS`` so
        a stuck holder surfaces as ``TimeoutError`` instead of hanging forever,
        and the target generation must pass a SQLite integrity check before the
        pointer moves: a crash-truncated or corrupted generation is refused
        with the active snapshot untouched (G-065). The target is the newest
        retained generation that is neither the active one nor a generation
        abandoned by an earlier rollback (the retired set is derived from the
        activation history), so repeated rollbacks walk backwards instead of
        oscillating between two generations. Without usable history the
        behaviour falls back to the newest retained generation behind the
        current one. Callers that already hold the lock must not call this
        method.
        """
        handle = self._acquire_lock(ROLLBACK_LOCK_TIMEOUT_SECONDS)
        try:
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
            self._validate_rollback_target(candidates[-1])
            self._activate(previous, operation="rollback")
            return previous
        finally:
            handle.close()

    def _acquire_lock(self, timeout: float) -> IO[str]:
        """Open and exclusively lock the store lock, failing after ``timeout``."""
        self.root.mkdir(parents=True, exist_ok=True)
        handle = self.lock_path.open("a+")
        if fcntl is None:  # degraded platforms: no exclusion available
            return handle
        deadline = time.monotonic() + max(timeout, 0.0)
        while True:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                return handle
            except OSError:
                if time.monotonic() >= deadline:
                    handle.close()
                    raise TimeoutError(
                        f"snapshot store lock not acquired within {timeout}s: "
                        f"{self.lock_path}"
                    ) from None
                time.sleep(0.02)

    def _validate_rollback_target(self, candidate: Path) -> None:
        """Refuse to activate a corrupted generation; the pointer never moves."""
        database = candidate / SNAPSHOT_FILENAME
        if not database.is_file():
            raise RuntimeError(
                f"rollback refused: target generation {candidate.name} has no "
                "snapshot database"
            )
        try:
            connection = sqlite3.connect(read_only_uri(database), uri=True)
            try:
                messages = [
                    str(row[0]) for row in connection.execute("PRAGMA integrity_check")
                ]
            finally:
                connection.close()
        except sqlite3.DatabaseError as exc:
            raise RuntimeError(
                f"rollback refused: target generation {candidate.name} failed the "
                f"integrity check ({exc})"
            ) from None
        if messages != ["ok"]:
            raise RuntimeError(
                f"rollback refused: target generation {candidate.name} failed the "
                f"integrity check ({'; '.join(messages)})"
            )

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
        # Rolled-back (bad) generations must not crowd out a good rollback target.
        retired = self._retired_generations()
        others.sort(key=lambda path: (path.name.split("-", 1)[1] not in retired, path.name))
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
            try:
                shutil.rmtree(stale)
            except OSError as exc:
                warnings.warn(
                    f"failed to remove stale snapshot generation {stale}: {exc}",
                    RuntimeWarning,
                    stacklevel=2,
                )

    # ------------------------------------------------------------------- lock
    @contextlib.contextmanager
    def locked(self, timeout: float | None = None) -> Iterator[None]:
        """Serialize coordinated runs on this store across processes.

        With ``timeout=None`` (the default) acquisition blocks until the lock
        is free, matching the historical behaviour. With a positive ``timeout``
        acquisition is bounded: a stuck holder surfaces as ``TimeoutError``
        naming the lock path instead of blocking the caller forever (the same
        fail-fast contract ``rollback`` applies to its own acquisition). On
        platforms without ``fcntl`` this lock degrades to a warned no-op so
        imports stay portable — but destructive whole-store operations that
        depend on exclusion (``migrate_to_v3``) refuse to run on such
        platforms instead of relying on this degraded mode.
        """
        self.root.mkdir(parents=True, exist_ok=True)
        handle = self.lock_path.open("a+")
        try:
            if fcntl is None:
                warnings.warn(
                    "fcntl is unavailable; snapshot store lock is degraded to a no-op",
                    RuntimeWarning,
                    stacklevel=2,
                )
            elif timeout is None:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
            else:
                deadline = time.monotonic() + max(timeout, 0.0)
                while True:
                    try:
                        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except OSError:
                        if time.monotonic() >= deadline:
                            raise TimeoutError(
                                f"snapshot store lock not acquired within "
                                f"{max(timeout, 0.0)}s: {self.lock_path}"
                            ) from None
                        time.sleep(0.02)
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

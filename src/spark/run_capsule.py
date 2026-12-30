"""SPARK Run Capsule: content-addressed reproducibility record for an experiment."""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import platform
import tempfile
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from spark import __version__

SCHEMA_VERSION = "spark.run-capsule/v1"
MAX_MANIFEST_ENTRIES = 100_000


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _canonical(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def _resolve_input(value: str | Path, base: Path) -> Path:
    """Resolve an input path for hashing.

    Absolute paths are used as-is. Relative paths resolve against the working
    directory first, then against the capsule folder, so a capsule and its
    sibling inputs stay portable across ``data/`` and ``out/`` directories.
    """
    path = Path(value)
    if path.is_absolute():
        resolved = path.resolve()
        if not resolved.is_file():
            raise FileNotFoundError(f"file does not exist: {path}")
        return resolved
    for root in (Path.cwd(), base):
        candidate = root / path
        if candidate.is_file():
            return candidate.resolve()
    raise FileNotFoundError(
        f"file does not exist relative to the working directory or the capsule folder: {path}"
    )


def _file_entry(value: str | Path, role: str, base: Path) -> dict[str, Any]:
    resolved = _resolve_input(value, base)
    try:
        portable_path = Path(os.path.relpath(resolved, base.resolve())).as_posix()
    except ValueError:
        # Different filesystem roots (for example, separate Windows drives).
        portable_path = str(resolved)
    return {
        "path": portable_path,
        "role": role,
        "size_bytes": resolved.stat().st_size,
        "sha256": _sha256(resolved),
    }


def create_capsule(
    output: str | Path,
    *,
    inputs: Sequence[str | Path],
    artifacts: Sequence[str | Path] = (),
    config: dict[str, Any] | None = None,
    evaluation_id: str | None = None,
    code_revision: str | None = None,
) -> dict[str, Any]:
    """Create an auditable manifest; files are hashed, never copied or modified."""
    destination = Path(output)
    destination.parent.mkdir(parents=True, exist_ok=True)
    base = destination.parent.resolve()
    if not inputs:
        raise ValueError("at least one source input is required")
    if config is not None and not isinstance(config, dict):
        raise TypeError("config must be a JSON object")
    # Validate config before hashing or writing anything.
    _canonical(config or {})
    source_entries = [_file_entry(item, "source", base) for item in inputs]
    artifact_entries = [_file_entry(item, "artifact", base) for item in artifacts]
    payload: dict[str, Any] = {
        "schema": SCHEMA_VERSION,
        "created_at": datetime.now(UTC).isoformat(),
        "spark_version": __version__,
        "runtime": {
            "python": platform.python_version(),
            "implementation": platform.python_implementation(),
            "platform": platform.platform(),
        },
        "evaluation_id": evaluation_id,
        "code_revision": code_revision,
        "config": config or {},
        "sources": source_entries,
        "artifacts": artifact_entries,
    }
    payload["capsule_sha256"] = hashlib.sha256(_canonical(payload)).hexdigest()
    raw = _canonical(payload) + b"\n"
    existing_mode: int | None = None
    if destination.exists():
        try:
            existing_mode = destination.stat().st_mode & 0o777
        except OSError:
            existing_mode = None
    fd, tmp_name = tempfile.mkstemp(prefix=".capsule-", suffix=".tmp", dir=destination.parent)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        if existing_mode is not None:
            os.chmod(tmp_name, existing_mode)
        os.replace(tmp_name, destination)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    return payload


def verify_capsule(
    manifest: str | Path, *, allow_outside_paths: bool = False
) -> dict[str, Any]:
    """Verify capsule self-integrity and every referenced source/artifact file.

    A manifest is not trusted to point outside its own folder by default: any
    entry whose path escapes the manifest directory is reported as
    ``path_escape`` and never opened, so an untrusted manifest cannot probe
    arbitrary files. Pass ``allow_outside_paths=True`` only for trusted
    manifests that deliberately reference sibling directories.
    """
    path = Path(manifest)
    base = path.parent.resolve()
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict) or payload.get("schema") != SCHEMA_VERSION:
        raise ValueError("unsupported SPARK Run Capsule schema")
    expected = payload.get("capsule_sha256")
    unsigned = {key: value for key, value in payload.items() if key != "capsule_sha256"}
    actual = hashlib.sha256(_canonical(unsigned)).hexdigest()
    issues: list[dict[str, str]] = []
    if not isinstance(expected, str) or not hmac.compare_digest(
        expected.encode("utf-8"), actual.encode("utf-8")
    ):
        issues.append({"kind": "manifest", "path": str(path), "status": "hash_mismatch"})

    verified_files = 0
    for group in ("sources", "artifacts"):
        entries = payload.get(group)
        if not isinstance(entries, list) or len(entries) > MAX_MANIFEST_ENTRIES:
            issues.append({"kind": group, "path": "", "status": "invalid_manifest"})
            continue
        for entry in entries:
            if not isinstance(entry, dict) or not isinstance(entry.get("path"), str):
                issues.append({"kind": group, "path": "", "status": "invalid_entry"})
                continue
            item = Path(entry["path"])
            target = item if item.is_absolute() else path.parent / item
            if not allow_outside_paths:
                try:
                    resolved = target.resolve()
                except OSError:
                    issues.append(
                        {"kind": group, "path": entry["path"], "status": "path_escape"}
                    )
                    continue
                if base not in resolved.parents:
                    issues.append(
                        {"kind": group, "path": entry["path"], "status": "path_escape"}
                    )
                    continue
            if not target.is_file():
                status = "missing"
            elif target.stat().st_size != entry.get("size_bytes"):
                status = "size_mismatch"
            elif not isinstance(entry.get("sha256"), str) or not hmac.compare_digest(
                _sha256(target), entry["sha256"]
            ):
                status = "hash_mismatch"
            else:
                status = "verified"
                verified_files += 1
            if status != "verified":
                issues.append({"kind": group, "path": entry["path"], "status": status})
    return {
        "valid": not issues,
        "capsule_sha256": expected,
        "verified_files": verified_files,
        "issues": issues,
    }

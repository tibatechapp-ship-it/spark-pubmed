"""Exact cosine-similarity vector index using optional FAISS CPU bindings.

Each saved index is an immutable generation. A single atomically replaced
manifest selects the active generation and binds the index and ID sidecar by
SHA-256, preventing mixed-generation pairs after interruption.
"""
from __future__ import annotations

import collections.abc
import hashlib
import json
import os
import pathlib
import re
import uuid


_GENERATION_RE = re.compile(r"^[0-9a-f]{32}$")


def _dependencies():
    try:
        import faiss
        import numpy as np
    except ImportError as exc:
        raise RuntimeError(
            "Install the optional SPARK vector dependencies before using FAISS"
        ) from exc
    return faiss, np


def _sha256(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _fsync_file(path: pathlib.Path) -> None:
    with path.open("rb") as stream:
        os.fsync(stream.fileno())


def _fsync_directory(path: pathlib.Path) -> None:
    """Persist directory entries on POSIX before publishing their manifest."""
    if os.name != "posix":
        return
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


class FaissCosineIndex:
    """Small exact-search baseline; ANN variants remain benchmark-gated."""

    def __init__(self, index, identifiers: list[str]) -> None:
        self._index = index
        self._identifiers = identifiers

    @classmethod
    def build(
        cls, vectors, identifiers: collections.abc.Sequence[str]
    ) -> FaissCosineIndex:
        faiss, np = _dependencies()
        matrix = np.asarray(vectors, dtype="float32")
        ids = [str(value) for value in identifiers]
        if matrix.ndim != 2 or matrix.shape[0] != len(ids) or not ids:
            raise ValueError("vectors must be a non-empty 2D matrix matching identifiers")
        if len(set(ids)) != len(ids) or any(not value for value in ids):
            raise ValueError("identifiers must be unique non-empty strings")
        if not np.isfinite(matrix).all():
            raise ValueError("vectors must contain only finite values")
        norms = np.linalg.norm(matrix, axis=1)
        if np.any(norms == 0):
            raise ValueError("zero vectors cannot be cosine-normalized")
        matrix = matrix.copy()
        faiss.normalize_L2(matrix)
        index = faiss.IndexFlatIP(int(matrix.shape[1]))
        index.add(matrix)
        return cls(index, ids)

    def search(self, query_vector, *, limit: int = 10) -> list[tuple[str, float]]:
        faiss, np = _dependencies()
        query = np.asarray(query_vector, dtype="float32")
        if query.ndim == 1:
            query = query.reshape(1, -1)
        if query.ndim != 2 or query.shape[0] != 1:
            raise ValueError("query_vector must be one vector")
        if query.shape[1] != self._index.d or not np.isfinite(query).all():
            raise ValueError("query vector dimension or values are invalid")
        if not 1 <= limit <= len(self._identifiers):
            raise ValueError("limit must be between 1 and the index size")
        if np.linalg.norm(query) == 0:
            raise ValueError("zero query vector cannot be cosine-normalized")
        query = query.copy()
        faiss.normalize_L2(query)
        scores, positions = self._index.search(query, limit)
        return [
            (self._identifiers[int(position)], float(score))
            for position, score in zip(positions[0], scores[0], strict=True)
            if int(position) >= 0
        ]

    def save(self, index_path: str | pathlib.Path) -> None:
        """Persist a new immutable generation, then atomically select it."""
        faiss, _ = _dependencies()
        target = pathlib.Path(index_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        generations = target.parent / f"{target.name}.generations"
        generations.mkdir(parents=True, exist_ok=True)
        _fsync_directory(target.parent)

        generation = uuid.uuid4().hex
        generation_dir = generations / generation
        generation_dir.mkdir()
        index_file = generation_dir / "index.faiss"
        ids_file = generation_dir / "ids.json"
        manifest_path = target.with_suffix(target.suffix + ".manifest.json")
        manifest_tmp = manifest_path.with_name(
            manifest_path.name + f".{generation}.tmp"
        )

        faiss.write_index(self._index, str(index_file))
        _fsync_file(index_file)
        with ids_file.open("w", encoding="utf-8") as stream:
            json.dump(self._identifiers, stream, ensure_ascii=False, separators=(",", ":"))
            stream.flush()
            os.fsync(stream.fileno())
        _fsync_directory(generation_dir)
        _fsync_directory(generations)

        manifest = {
            "schema": "spark.faiss-generation/v1",
            "generation": generation,
            "index_sha256": _sha256(index_file),
            "ids_sha256": _sha256(ids_file),
            "count": len(self._identifiers),
        }
        with manifest_tmp.open("w", encoding="utf-8") as stream:
            json.dump(manifest, stream, sort_keys=True, separators=(",", ":"))
            stream.flush()
            os.fsync(stream.fileno())
        # This one pointer replacement is the only publication/commit point.
        os.replace(manifest_tmp, manifest_path)
        _fsync_directory(target.parent)

    @classmethod
    def load(cls, index_path: str | pathlib.Path) -> FaissCosineIndex:
        faiss, _ = _dependencies()
        target = pathlib.Path(index_path)
        manifest_path = target.with_suffix(target.suffix + ".manifest.json")
        if not manifest_path.is_file():
            raise ValueError(
                "vector generation manifest is missing; rebuild legacy vector artifacts"
            )
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        generation = manifest.get("generation")
        if (
            manifest.get("schema") != "spark.faiss-generation/v1"
            or not isinstance(generation, str)
            or not _GENERATION_RE.fullmatch(generation)
        ):
            raise ValueError("invalid vector generation manifest")

        generation_dir = target.parent / f"{target.name}.generations" / generation
        index_file = generation_dir / "index.faiss"
        ids_file = generation_dir / "ids.json"
        if not index_file.is_file() or not ids_file.is_file():
            raise ValueError("active vector generation is incomplete")
        if _sha256(index_file) != manifest.get("index_sha256"):
            raise ValueError("vector index generation checksum mismatch")
        if _sha256(ids_file) != manifest.get("ids_sha256"):
            raise ValueError("vector ID generation checksum mismatch")

        identifiers = json.loads(ids_file.read_text(encoding="utf-8"))
        if (
            not isinstance(identifiers, list)
            or not all(isinstance(value, str) and value for value in identifiers)
            or len(identifiers) != manifest.get("count")
            or len(set(identifiers)) != len(identifiers)
        ):
            raise ValueError("invalid vector identifier generation")
        index = faiss.read_index(str(index_file))
        if index.ntotal != len(identifiers):
            raise ValueError("vector index and identifier generation are inconsistent")
        return cls(index, identifiers)

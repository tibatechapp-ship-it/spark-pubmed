"""Exact cosine-similarity vector index using optional FAISS CPU bindings."""
from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path


def _dependencies():
    try:
        import faiss
        import numpy as np
    except ImportError as exc:
        raise RuntimeError(
            "Install the optional SPARK vector dependencies before using FAISS"
        ) from exc
    return faiss, np


class FaissCosineIndex:
    """Small exact-search baseline; ANN variants remain benchmark-gated."""

    def __init__(self, index, identifiers: list[str]) -> None:
        self._index = index
        self._identifiers = identifiers

    @classmethod
    def build(cls, vectors, identifiers: Sequence[str]) -> FaissCosineIndex:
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
        _, np = _dependencies()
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
        faiss, _ = _dependencies()
        faiss.normalize_L2(query)
        scores, positions = self._index.search(query, limit)
        return [
            (self._identifiers[int(position)], float(score))
            for position, score in zip(positions[0], scores[0], strict=True)
            if int(position) >= 0
        ]

    def save(self, index_path: str | Path) -> None:
        faiss, _ = _dependencies()
        target = Path(index_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        ids_path = target.with_suffix(target.suffix + ".ids.json")
        temporary = target.with_suffix(target.suffix + ".tmp")
        ids_temporary = ids_path.with_name(ids_path.name + ".tmp")
        faiss.write_index(self._index, str(temporary))
        temporary.replace(target)
        # Both writes land through atomic replace; load() additionally checks
        # index.ntotal against the sidecar so a partial pair fails closed.
        ids_temporary.write_text(
            json.dumps(self._identifiers, ensure_ascii=False), encoding="utf-8"
        )
        ids_temporary.replace(ids_path)

    @classmethod
    def load(cls, index_path: str | Path) -> FaissCosineIndex:
        faiss, _ = _dependencies()
        target = Path(index_path)
        ids_path = target.with_suffix(target.suffix + ".ids.json")
        identifiers = json.loads(ids_path.read_text(encoding="utf-8"))
        if not isinstance(identifiers, list) or not all(
            isinstance(value, str) and value for value in identifiers
        ):
            raise ValueError("invalid vector identifier sidecar")
        index = faiss.read_index(str(target))
        if index.ntotal != len(identifiers):
            raise ValueError("vector index and identifier sidecar are inconsistent")
        return cls(index, identifiers)

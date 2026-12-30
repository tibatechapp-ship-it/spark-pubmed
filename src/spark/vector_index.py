"""Exact cosine-similarity vector index using optional FAISS CPU bindings.

Each saved index is an immutable generation. A single atomically replaced
manifest selects the active generation and binds the index and ID sidecar by
SHA-256, preventing mixed-generation pairs after interruption. The manifest
also binds the generation to its embedding-model identity and the corpus
version it was built from, so vectors produced by a different model or over
different corpus bytes can never be loaded silently against an unrelated
text index.
"""
from __future__ import annotations

import collections.abc
import hashlib
import json
import os
import pathlib
import re
import uuid

SCHEMA_VERSION = "spark.faiss-generation/v2"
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

    def __len__(self) -> int:
        """Number of identifiers the index can return."""
        return len(self._identifiers)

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

    def save(
        self,
        index_path: str | pathlib.Path,
        *,
        embedding_model: str,
        corpus_sha256: str,
    ) -> None:
        """Persist a new immutable generation, then atomically select it.

        ``embedding_model`` names the model that produced the vectors and
        ``corpus_sha256`` pins the corpus bytes the index was built over;
        both are required so a vector generation can never be published
        without its identity.
        """
        faiss, _ = _dependencies()
        if not isinstance(embedding_model, str) or not embedding_model.strip():
            raise ValueError("embedding_model must be a non-empty string")
        if not isinstance(corpus_sha256, str) or not corpus_sha256.strip():
            raise ValueError("corpus_sha256 must be a non-empty string")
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
            "schema": SCHEMA_VERSION,
            "generation": generation,
            "index_sha256": _sha256(index_file),
            "ids_sha256": _sha256(ids_file),
            "count": len(self._identifiers),
            "embedding_model": embedding_model,
            "embedding_dimension": int(self._index.d),
            "corpus_sha256": corpus_sha256,
        }
        with manifest_tmp.open("w", encoding="utf-8") as stream:
            json.dump(manifest, stream, sort_keys=True, separators=(",", ":"))
            stream.flush()
            os.fsync(stream.fileno())
        # This one pointer replacement is the only publication/commit point.
        os.replace(manifest_tmp, manifest_path)
        _fsync_directory(target.parent)

    @classmethod
    def load(
        cls,
        index_path: str | pathlib.Path,
        *,
        expect_embedding_model: str | None = None,
        expect_corpus_sha256: str | None = None,
    ) -> FaissCosineIndex:
        """Load the active generation and enforce its recorded identity.

        Pass ``expect_embedding_model`` / ``expect_corpus_sha256`` to fail
        closed when the on-disk generation was built by a different model or
        over different corpus bytes. Legacy manifests without identity fields
        are rejected: rebuild the vector artifacts.
        """
        faiss, _ = _dependencies()
        target = pathlib.Path(index_path)
        manifest_path = target.with_suffix(target.suffix + ".manifest.json")
        if not manifest_path.is_file():
            raise ValueError(
                "vector generation manifest is missing; rebuild legacy vector artifacts"
            )
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        generation = manifest.get("generation")
        if manifest.get("schema") != SCHEMA_VERSION or not isinstance(generation, str):
            raise ValueError(
                f"unsupported vector generation manifest schema {manifest.get('schema')!r}; "
                "rebuild the vector artifacts"
            )
        if not _GENERATION_RE.fullmatch(generation):
            raise ValueError("invalid vector generation manifest")
        embedding_model = manifest.get("embedding_model")
        corpus_sha256 = manifest.get("corpus_sha256")
        if not isinstance(embedding_model, str) or not embedding_model.strip():
            raise ValueError("vector manifest lacks an embedding-model identity")
        if not isinstance(corpus_sha256, str) or not corpus_sha256.strip():
            raise ValueError("vector manifest lacks a corpus identity")
        if expect_embedding_model is not None and embedding_model != expect_embedding_model:
            raise ValueError(
                f"vector index was built with embedding model {embedding_model!r}, "
                f"but {expect_embedding_model!r} is expected"
            )
        if expect_corpus_sha256 is not None and corpus_sha256 != expect_corpus_sha256:
            raise ValueError(
                "vector index was built over corpus "
                f"{corpus_sha256[:12]}... but corpus {expect_corpus_sha256[:12]}... is expected"
            )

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
        if index.d != manifest.get("embedding_dimension"):
            raise ValueError("vector index dimension does not match its manifest")
        return cls(index, identifiers)

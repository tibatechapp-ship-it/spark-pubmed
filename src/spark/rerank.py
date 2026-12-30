"""Bounded local-only Cross-Encoder reranking (optional dependency)."""
from __future__ import annotations

import threading
import warnings
from collections import OrderedDict
from collections.abc import Sequence
from pathlib import Path
from typing import Any

MAX_CACHED_MODELS = 2
MAX_PASSAGE_WARN_CHARS = 2000
_CACHE_LOCK = threading.Lock()
_MODEL_CACHE: OrderedDict[tuple[str, str], Any] = OrderedDict()


def clear_reranker_cache() -> None:
    """Drop cached model instances (tests and explicit reload workflows)."""
    with _CACHE_LOCK:
        _MODEL_CACHE.clear()


def rerank(
    model_path: str | Path,
    query: str,
    passages: Sequence[str],
    *,
    top_k: int = 20,
    batch_size: int = 16,
    device: str = "cpu",
) -> list[dict[str, Any]]:
    """Rerank a bounded candidate set using a locally staged model.

    Loaded models are kept in a bounded thread-safe LRU cache keyed by
    ``(resolved path, device)`` so batch callers reuse weights safely without
    unbounded memory growth.
    """
    path = Path(model_path)
    if not path.exists():
        raise FileNotFoundError(f"Reranker model must be staged locally: {path}")
    if not path.is_dir():
        raise NotADirectoryError(f"Reranker model path must be a local directory: {path}")
    if not query.strip() or not passages or any(not item.strip() for item in passages):
        raise ValueError("query and passages must be non-empty")
    if len(passages) > 200:
        raise ValueError("reranking is limited to 200 candidates per call")
    if not 1 <= top_k <= len(passages):
        raise ValueError("top_k must be between 1 and the candidate count")
    if not 1 <= batch_size <= 128:
        raise ValueError("batch_size must be between 1 and 128")
    key = (str(path.resolve()), device)
    with _CACHE_LOCK:
        model = _MODEL_CACHE.get(key)
        if model is not None:
            _MODEL_CACHE.move_to_end(key)
    if model is None:
        try:
            from sentence_transformers import CrossEncoder
        except ImportError as exc:
            raise RuntimeError(
                "Install the optional SPARK semantic dependencies before reranking"
            ) from exc
        model = CrossEncoder(
            str(path),
            device=device,
            local_files_only=True,
            trust_remote_code=False,
        )
        with _CACHE_LOCK:
            _MODEL_CACHE[key] = model
            _MODEL_CACHE.move_to_end(key)
            while len(_MODEL_CACHE) > MAX_CACHED_MODELS:
                _MODEL_CACHE.popitem(last=False)
    if any(len(item) > MAX_PASSAGE_WARN_CHARS for item in passages):
        warnings.warn(
            f"One or more passages exceed {MAX_PASSAGE_WARN_CHARS} chars and may be truncated "
            "by the CrossEncoder tokenizer",
            RuntimeWarning,
            stacklevel=2,
        )
    scores = model.predict(
        [(query, passage) for passage in passages],
        batch_size=batch_size,
        show_progress_bar=False,
    )
    ranked: list[dict[str, Any]] = sorted(
        (
            {"index": index, "text": text, "score": float(scores[index])}
            for index, text in enumerate(passages)
        ),
        key=lambda item: (-float(item["score"]), int(item["index"])),
    )
    return ranked[:top_k]

"""Bounded local-only Cross-Encoder reranking (optional dependency)."""
from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

# CrossEncoder construction reloads the model on every call; the cache keeps
# batch reranking affordable. Keyed by (resolved path, device).
_MODEL_CACHE: dict[tuple[str, str], Any] = {}


def clear_reranker_cache() -> None:
    """Drop cached model instances (tests and explicit reload workflows)."""
    _MODEL_CACHE.clear()


def rerank(
    model_path: str | Path,
    query: str,
    passages: Sequence[str],
    *,
    top_k: int = 20,
    batch_size: int = 16,
) -> list[dict[str, Any]]:
    """Rerank a bounded candidate set using a locally staged model.

    Model instances are cached per (path, device) so repeated calls reuse the
    loaded weights instead of re-instantiating the model each time.
    """
    path = Path(model_path)
    if not path.exists():
        raise FileNotFoundError(f"Reranker model must be staged locally: {path}")
    if not query.strip() or not passages or any(not item.strip() for item in passages):
        raise ValueError("query and passages must be non-empty")
    if len(passages) > 200:
        raise ValueError("reranking is limited to 200 candidates per call")
    if not 1 <= top_k <= len(passages):
        raise ValueError("top_k must be between 1 and the candidate count")
    if not 1 <= batch_size <= 128:
        raise ValueError("batch_size must be between 1 and 128")
    key = (str(path.resolve()), "cpu")
    model = _MODEL_CACHE.get(key)
    if model is None:
        try:
            from sentence_transformers import CrossEncoder
        except ImportError as exc:
            raise RuntimeError(
                "Install the optional SPARK semantic dependencies before reranking"
            ) from exc
        model = CrossEncoder(
            str(path),
            device="cpu",
            local_files_only=True,
            trust_remote_code=False,
        )
        _MODEL_CACHE[key] = model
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

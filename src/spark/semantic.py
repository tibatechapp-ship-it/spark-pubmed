"""Local-only biomedical embedding adapter (optional dependency)."""
from __future__ import annotations

import threading
from collections import OrderedDict
from collections.abc import Sequence
from pathlib import Path
from typing import Any

MAX_CACHED_MODELS = 2
_CACHE_LOCK = threading.Lock()
_MODEL_CACHE: OrderedDict[tuple[str, str], Any] = OrderedDict()


def clear_model_cache() -> None:
    """Drop cached model instances (tests and explicit reload workflows)."""
    with _CACHE_LOCK:
        _MODEL_CACHE.clear()


def encode_texts(
    model_path: str | Path,
    texts: Sequence[str],
    *,
    device: str = "cpu",
    batch_size: int = 32,
):
    """Encode text with a pre-staged Sentence Transformers model.

    Network downloads and remote custom model code are deliberately disabled.
    Loaded models are kept in a bounded thread-safe LRU cache keyed by
    ``(resolved path, device)`` so batch callers reuse weights safely without
    unbounded memory growth.
    """
    path = Path(model_path)
    if not path.exists():
        raise FileNotFoundError(f"Model must be staged locally: {path}")
    if not path.is_dir():
        raise NotADirectoryError(f"Model path must be a local directory: {path}")
    if not texts or any(not text.strip() for text in texts):
        raise ValueError("texts must contain non-empty strings")
    if not 1 <= batch_size <= 512:
        raise ValueError("batch_size must be between 1 and 512")
    key = (str(path.resolve()), device)
    with _CACHE_LOCK:
        model = _MODEL_CACHE.get(key)
        if model is not None:
            _MODEL_CACHE.move_to_end(key)
    if model is None:
        try:
            from sentence_transformers import SentenceTransformer
        except ImportError as exc:
            raise RuntimeError(
                "Install the optional SPARK semantic dependencies before using embeddings"
            ) from exc
        model = SentenceTransformer(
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
    return model.encode(
        list(texts),
        batch_size=batch_size,
        convert_to_numpy=True,
        normalize_embeddings=True,
        show_progress_bar=False,
    )

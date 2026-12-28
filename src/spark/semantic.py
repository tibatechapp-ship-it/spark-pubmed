"""Local-only biomedical embedding adapter (optional dependency)."""
from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import Any

# Instantiating a SentenceTransformer loads several hundred megabytes of
# weights; batch callers (multi-file indexing) previously paid that cost on
# every call. The cache is keyed by (resolved path, device) and is optional
# per-call overhead-free. Concurrent first calls may load twice at worst.
_MODEL_CACHE: dict[tuple[str, str], Any] = {}


def clear_model_cache() -> None:
    """Drop cached model instances (tests and explicit reload workflows)."""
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
    Model instances are cached per (path, device) so repeated calls reuse the
    loaded weights instead of re-instantiating the model each time.
    """
    path = Path(model_path)
    if not path.exists():
        raise FileNotFoundError(f"Model must be staged locally: {path}")
    if not texts or any(not text.strip() for text in texts):
        raise ValueError("texts must contain non-empty strings")
    if not 1 <= batch_size <= 512:
        raise ValueError("batch_size must be between 1 and 512")
    key = (str(path.resolve()), device)
    model = _MODEL_CACHE.get(key)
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
        _MODEL_CACHE[key] = model
    return model.encode(
        list(texts),
        batch_size=batch_size,
        convert_to_numpy=True,
        normalize_embeddings=True,
        show_progress_bar=False,
    )

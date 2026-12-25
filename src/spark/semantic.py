"""Local-only biomedical embedding adapter (optional dependency)."""
from __future__ import annotations

from pathlib import Path
from collections.abc import Sequence


def encode_texts(
    model_path: str | Path,
    texts: Sequence[str],
    *,
    device: str = "cpu",
    batch_size: int = 32,
):
    """Encode text with a pre-staged Sentence Transformers model.

    Network downloads and remote custom model code are deliberately disabled.
    """
    path = Path(model_path)
    if not path.exists():
        raise FileNotFoundError(f"Model must be staged locally: {path}")
    if not texts or any(not text.strip() for text in texts):
        raise ValueError("texts must contain non-empty strings")
    if not 1 <= batch_size <= 512:
        raise ValueError("batch_size must be between 1 and 512")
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
    return model.encode(
        list(texts),
        batch_size=batch_size,
        convert_to_numpy=True,
        normalize_embeddings=True,
        show_progress_bar=False,
    )

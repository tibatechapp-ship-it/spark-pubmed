"""Pytest bootstrap: make CLI-subprocess tests hermetic.

``pyproject.toml`` sets ``pythonpath = ["src"]`` so the pytest process itself
imports the checked-out tree rather than any installed ``spark`` package, but
tests that spawn ``python -m spark.cli`` (and similar entry points) as
subprocesses depend on the child process' environment. Prepending the
repository's ``src/`` to ``PYTHONPATH`` here lets every environment-inheriting
subprocess import the checked-out tree without requiring
``pip install -e .`` first — completing the hermetic-runs contract documented
in ``pyproject.toml``. Subprocess call sites that already pass an explicit
``env`` (``_cli_env()`` in ``test_cli.py``, the manifest-script invocations in
``test_e0_judgments.py``) already include ``src`` and are unaffected.
"""
from __future__ import annotations

import os
from pathlib import Path

_SRC = str(Path(__file__).resolve().parent.parent / "src")


def _prepend_src_to_pythonpath() -> None:
    existing = os.environ.get("PYTHONPATH", "")
    if _SRC in existing.split(os.pathsep):
        return
    os.environ["PYTHONPATH"] = f"{_SRC}{os.pathsep}{existing}" if existing else _SRC


_prepend_src_to_pythonpath()

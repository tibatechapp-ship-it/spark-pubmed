"""Runtime configuration for SPARK, loaded from environment variables.

Defaults keep behavior stable for library users; operators override limits
through SPARK_* environment variables without code changes. Invalid values
fail closed at load time instead of being silently ignored.
"""
from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlparse

DEFAULT_SEARCH_LIMIT = 100
MAX_SEARCH_LIMIT = 1000
DEFAULT_MCP_REGISTRY_BASE = "https://registry.modelcontextprotocol.io"
DEFAULT_MCP_MAX_RESPONSE_BYTES = 2 * 1024 * 1024
DEFAULT_MCP_TIMEOUT_SECONDS = 10.0
DEFAULT_PUBMED_BASE = "https://eutils.ncbi.nlm.nih.gov"
DEFAULT_PUBMED_TIMEOUT_SECONDS = 15.0
DEFAULT_BASELINE_BASE = "https://ftp.ncbi.nlm.nih.gov/pubmed/baseline/"
DEFAULT_BASELINE_TIMEOUT_SECONDS = 30.0


@dataclass(frozen=True)
class Settings:
    """Bounded runtime settings; every field has a safe default."""

    default_search_limit: int = DEFAULT_SEARCH_LIMIT
    max_search_limit: int = MAX_SEARCH_LIMIT
    mcp_registry_base: str = DEFAULT_MCP_REGISTRY_BASE
    mcp_max_response_bytes: int = DEFAULT_MCP_MAX_RESPONSE_BYTES
    mcp_timeout_seconds: float = DEFAULT_MCP_TIMEOUT_SECONDS
    pubmed_base: str = DEFAULT_PUBMED_BASE
    pubmed_timeout_seconds: float = DEFAULT_PUBMED_TIMEOUT_SECONDS
    pubmed_api_key: str = ""
    baseline_base: str = DEFAULT_BASELINE_BASE
    baseline_timeout_seconds: float = DEFAULT_BASELINE_TIMEOUT_SECONDS


def _bounded_int(
    env: Mapping[str, str], name: str, default: int, minimum: int, maximum: int
) -> int:
    raw = env.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} must be between {minimum} and {maximum}")
    return value


def _bounded_float(
    env: Mapping[str, str], name: str, default: float, minimum: float, maximum: float
) -> float:
    raw = env.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc
    if not minimum <= value <= maximum:
        raise ValueError(f"{name} must be between {minimum} and {maximum}")
    return value


def _https_url(env: Mapping[str, str], name: str, default: str) -> str:
    value = (env.get(name) or "").strip() or default
    parsed = urlparse(value)
    if parsed.scheme != "https" or not parsed.hostname:
        raise ValueError(f"{name} must be an HTTPS URL")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError(f"{name} must not embed user information")
    return value


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Load settings from ``env`` (defaults to ``os.environ``), failing closed."""
    source = os.environ if env is None else env
    default_search_limit = _bounded_int(
        source, "SPARK_DEFAULT_SEARCH_LIMIT", DEFAULT_SEARCH_LIMIT, 1, 10_000
    )
    max_search_limit = _bounded_int(
        source, "SPARK_MAX_SEARCH_LIMIT", MAX_SEARCH_LIMIT, 1, 100_000
    )
    if default_search_limit > max_search_limit:
        raise ValueError(
            "SPARK_DEFAULT_SEARCH_LIMIT must not exceed SPARK_MAX_SEARCH_LIMIT"
        )
    return Settings(
        default_search_limit=default_search_limit,
        max_search_limit=max_search_limit,
        mcp_registry_base=_https_url(
            source, "SPARK_MCP_REGISTRY_BASE", DEFAULT_MCP_REGISTRY_BASE
        ),
        mcp_max_response_bytes=_bounded_int(
            source,
            "SPARK_MCP_MAX_RESPONSE_BYTES",
            DEFAULT_MCP_MAX_RESPONSE_BYTES,
            65_536,
            16 * 1024 * 1024,
        ),
        mcp_timeout_seconds=_bounded_float(
            source, "SPARK_MCP_TIMEOUT_SECONDS", DEFAULT_MCP_TIMEOUT_SECONDS, 1.0, 120.0
        ),
        pubmed_base=_https_url(source, "SPARK_PUBMED_BASE", DEFAULT_PUBMED_BASE),
        pubmed_timeout_seconds=_bounded_float(
            source, "SPARK_PUBMED_TIMEOUT_SECONDS", DEFAULT_PUBMED_TIMEOUT_SECONDS, 1.0, 120.0
        ),
        pubmed_api_key=(source.get("SPARK_PUBMED_API_KEY") or "").strip(),
        baseline_base=_https_url(source, "SPARK_BASELINE_BASE", DEFAULT_BASELINE_BASE),
        baseline_timeout_seconds=_bounded_float(
            source, "SPARK_BASELINE_TIMEOUT_SECONDS", DEFAULT_BASELINE_TIMEOUT_SECONDS, 1.0, 120.0
        ),
    )

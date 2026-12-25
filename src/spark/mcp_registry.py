"""Safe metadata-only discovery for the official MCP server registry.

This module never installs, downloads, launches, or invokes discovered servers.
"""
from __future__ import annotations

import json
from typing import Any
from urllib.error import URLError
from urllib.parse import urlencode, urlparse
from urllib.request import Request, urlopen

REGISTRY_BASE = "https://registry.modelcontextprotocol.io"
MAX_RESPONSE_BYTES = 2 * 1024 * 1024


def _fetch_json(url: str, *, timeout: float = 10.0) -> dict[str, Any]:
    request = Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": "SPARK-MCP-metadata-discovery/0.1",
        },
    )
    try:
        with urlopen(request, timeout=timeout) as response:
            final_url = urlparse(response.geturl())
            trusted_host = final_url.hostname == "registry.modelcontextprotocol.io"
            if final_url.scheme != "https" or not trusted_host:
                raise ValueError("Registry redirected outside the trusted HTTPS origin")
            raw = response.read(MAX_RESPONSE_BYTES + 1)
    except URLError as exc:
        raise RuntimeError(f"MCP registry request failed: {exc}") from exc
    if len(raw) > MAX_RESPONSE_BYTES:
        raise ValueError("MCP registry response exceeded the 2 MiB safety limit")
    payload = json.loads(raw)
    if not isinstance(payload, dict):
        raise ValueError("MCP registry response must be a JSON object")
    return payload


def search_servers(
    query: str,
    *,
    limit: int = 25,
    max_pages: int = 2,
    timeout: float = 10.0,
) -> list[dict[str, Any]]:
    """Search active latest-version server metadata; never execute a result."""
    term = query.strip()
    if len(term) < 3:
        raise ValueError("MCP registry search requires at least 3 characters")
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    if not 1 <= max_pages <= 10:
        raise ValueError("max_pages must be between 1 and 10")

    cursor: str | None = None
    seen_cursors: set[str] = set()
    results: list[dict[str, Any]] = []
    for _ in range(max_pages):
        params: dict[str, str | int] = {
            "search": term,
            "version": "latest",
            "limit": limit,
        }
        if cursor:
            params["cursor"] = cursor
        payload = _fetch_json(
            f"{REGISTRY_BASE}/v0.1/servers?{urlencode(params)}",
            timeout=timeout,
        )
        servers = payload.get("servers")
        metadata = payload.get("metadata")
        if not isinstance(servers, list) or not isinstance(metadata, dict):
            raise ValueError("MCP registry response is missing servers/metadata")
        for item in servers:
            if not isinstance(item, dict) or not isinstance(item.get("server"), dict):
                continue
            server = item["server"]
            meta = item.get("_meta")
            official = (
                meta.get("io.modelcontextprotocol.registry/official", {})
                if isinstance(meta, dict) else {}
            )
            if not isinstance(official, dict):
                official = {}
            # The API's latest filter can still return a deprecated latest version.
            if official.get("status") != "active" or official.get("isLatest") is not True:
                continue
            results.append({
                "name": server.get("name"),
                "version": server.get("version"),
                "description": server.get("description", ""),
                "status": official.get("status"),
                "published_at": official.get("publishedAt"),
                "capabilities": server.get("capabilities", []),
                "packages": server.get("packages", []),
                "remotes": server.get("remotes", []),
                "execution_authorized": False,
            })
        next_cursor = metadata.get("nextCursor")
        if not isinstance(next_cursor, str) or not next_cursor:
            break
        if next_cursor in seen_cursors:
            raise ValueError("MCP registry returned a repeated pagination cursor")
        seen_cursors.add(next_cursor)
        cursor = next_cursor
    return results

"""Tests for safe MCP registry metadata discovery."""
from __future__ import annotations

import unittest
from unittest.mock import patch

from spark.mcp_registry import search_servers

ACTIVE = {
    "servers": [{
        "server": {
            "name": "org.example/biomedical",
            "version": "1.2.0",
            "description": "Biomedical search tools",
            "packages": [{"registryType": "pypi", "name": "example"}],
        },
        "_meta": {
            "io.modelcontextprotocol.registry/official": {
                "status": "active",
                "isLatest": True,
                "publishedAt": "2026-12-01T00:00:00Z",
            }
        },
    }],
    "metadata": {"nextCursor": None},
}


class TestMcpRegistry(unittest.TestCase):
    def test_active_latest_metadata_only(self) -> None:
        with patch("spark.mcp_registry._fetch_json", return_value=ACTIVE):
            result = search_servers("biomedical")
        self.assertEqual(result[0]["name"], "org.example/biomedical")
        self.assertFalse(result[0]["execution_authorized"])

    def test_short_search_rejected_before_network(self) -> None:
        with patch("spark.mcp_registry._fetch_json") as fetch:
            with self.assertRaises(ValueError):
                search_servers("ab")
            fetch.assert_not_called()

    def test_malformed_payload_rejected(self) -> None:
        with patch("spark.mcp_registry._fetch_json", return_value={"items": []}):
            with self.assertRaisesRegex(ValueError, "servers/metadata"):
                search_servers("biomedical")

    def test_deprecated_latest_is_not_approved(self) -> None:
        payload = {
            "servers": [{
                "server": {"name": "org.example/old", "version": "1.0"},
                "_meta": {
                    "io.modelcontextprotocol.registry/official": {
                        "status": "deprecated",
                        "isLatest": True,
                    }
                },
            }],
            "metadata": {"nextCursor": None},
        }
        with patch("spark.mcp_registry._fetch_json", return_value=payload):
            self.assertEqual(search_servers("biomedical"), [])

    def test_cursor_pagination_is_bounded_and_opaque(self) -> None:
        second = {"servers": [], "metadata": {"nextCursor": None}}
        with patch(
            "spark.mcp_registry._fetch_json",
            side_effect=[{**ACTIVE, "metadata": {"nextCursor": "opaque-cursor"}}, second],
        ) as fetch:
            search_servers("biomedical", max_pages=2)
        self.assertEqual(fetch.call_count, 2)
        self.assertIn("cursor=opaque-cursor", fetch.call_args_list[1].args[0])


if __name__ == "__main__":
    unittest.main()

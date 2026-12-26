"""Contracts for environment-driven runtime configuration."""
from __future__ import annotations

import unittest

from spark.config import DEFAULT_MCP_REGISTRY_BASE, Settings, load_settings


class TestLoadSettings(unittest.TestCase):
    def test_defaults_are_stable(self) -> None:
        self.assertEqual(load_settings({}), Settings())
        self.assertEqual(
            DEFAULT_MCP_REGISTRY_BASE, "https://registry.modelcontextprotocol.io"
        )

    def test_environment_overrides_are_applied(self) -> None:
        settings = load_settings(
            {
                "SPARK_DEFAULT_SEARCH_LIMIT": "25",
                "SPARK_MAX_SEARCH_LIMIT": "500",
                "SPARK_MCP_MAX_RESPONSE_BYTES": "1048576",
                "SPARK_MCP_TIMEOUT_SECONDS": "30",
            }
        )
        self.assertEqual(settings.default_search_limit, 25)
        self.assertEqual(settings.max_search_limit, 500)
        self.assertEqual(settings.mcp_max_response_bytes, 1_048_576)
        self.assertEqual(settings.mcp_timeout_seconds, 30.0)

    def test_registry_base_override_is_https_only(self) -> None:
        settings = load_settings({"SPARK_MCP_REGISTRY_BASE": "https://mirror.example.com"})
        self.assertEqual(settings.mcp_registry_base, "https://mirror.example.com")
        with self.assertRaisesRegex(ValueError, "HTTPS"):
            load_settings({"SPARK_MCP_REGISTRY_BASE": "http://mirror.example.com"})

    def test_invalid_values_fail_closed(self) -> None:
        with self.assertRaises(ValueError):
            load_settings({"SPARK_MAX_SEARCH_LIMIT": "zero"})
        with self.assertRaises(ValueError):
            load_settings({"SPARK_MAX_SEARCH_LIMIT": "999999"})
        with self.assertRaises(ValueError):
            load_settings({"SPARK_MCP_TIMEOUT_SECONDS": "0.5"})

    def test_empty_values_keep_defaults(self) -> None:
        settings = load_settings({"SPARK_DEFAULT_SEARCH_LIMIT": "  "})
        self.assertEqual(settings.default_search_limit, 100)

    def test_pubmed_settings_default_to_ncbi_https_without_key(self) -> None:
        settings = load_settings({})
        self.assertEqual(settings.pubmed_base, "https://eutils.ncbi.nlm.nih.gov")
        self.assertEqual(settings.pubmed_timeout_seconds, 15.0)
        self.assertEqual(settings.pubmed_api_key, "")

    def test_pubmed_base_override_is_https_only(self) -> None:
        settings = load_settings({"SPARK_PUBMED_BASE": "https://mirror.example.com"})
        self.assertEqual(settings.pubmed_base, "https://mirror.example.com")
        with self.assertRaisesRegex(ValueError, "HTTPS"):
            load_settings({"SPARK_PUBMED_BASE": "http://mirror.example.com"})

    def test_pubmed_timeout_and_key_are_bounded(self) -> None:
        with self.assertRaises(ValueError):
            load_settings({"SPARK_PUBMED_TIMEOUT_SECONDS": "0.5"})
        with self.assertRaises(ValueError):
            load_settings({"SPARK_PUBMED_TIMEOUT_SECONDS": "500"})
        settings = load_settings({"SPARK_PUBMED_API_KEY": "  abc123  "})
        self.assertEqual(settings.pubmed_api_key, "abc123")


if __name__ == "__main__":
    unittest.main()

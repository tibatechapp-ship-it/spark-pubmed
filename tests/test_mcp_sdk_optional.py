"""In-process protocol integration test for the optional MCP SDK.

The SDK itself is optional, but once ``mcp`` is installed a broken internal
helper import must fail loudly: silently downgrading to a skip keeps CI green
while proving nothing about the protocol, so the health of the helper is its
own test.
"""
from __future__ import annotations

import unittest
from importlib.util import find_spec

MCP_AVAILABLE = find_spec("mcp") is not None


def _memory_helper_available() -> bool:
    """Return True when the SDK's in-memory server/client helper imports."""
    if not MCP_AVAILABLE:
        return False
    try:
        from mcp.shared.memory import (  # noqa: F401
            create_connected_server_and_client_session,
        )
    except ImportError:
        return False
    return True


def _build_test_server():
    from mcp.server.fastmcp import FastMCP

    server = FastMCP("SPARK MCP adapter test")

    @server.tool()
    def ping() -> str:
        """Return a stable test response."""
        return "pong"

    return server


@unittest.skipUnless(MCP_AVAILABLE, "install SPARK's optional MCP extra")
class TestMcpSdkHelperHealth(unittest.TestCase):
    def test_memory_helper_import_is_healthy(self) -> None:
        try:
            from mcp.shared.memory import (  # noqa: F401
                create_connected_server_and_client_session,
            )
        except ImportError as exc:
            self.fail(
                "the mcp SDK is installed but its in-memory helper import failed; "
                f"this must fail the suite instead of silently skipping: {exc}"
            )


@unittest.skipUnless(MCP_AVAILABLE, "install SPARK's optional MCP extra")
class TestMcpSdkInProcess(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = _build_test_server()

    @unittest.skipUnless(
        _memory_helper_available(), "mcp SDK in-memory helper is unavailable"
    )
    async def test_client_calls_in_process_server(self) -> None:
        from mcp.shared.memory import create_connected_server_and_client_session

        async with create_connected_server_and_client_session(self.server) as client:
            result = await client.call_tool("ping", {})
        self.assertFalse(result.isError)
        self.assertTrue(
            any(getattr(item, "text", None) == "pong" for item in result.content)
        )


if __name__ == "__main__":
    unittest.main()

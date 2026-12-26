"""In-process protocol integration test for the optional MCP SDK."""
from __future__ import annotations

import unittest
from importlib.util import find_spec

MCP_AVAILABLE = find_spec("mcp") is not None
MEMORY_HELPER_AVAILABLE = False
if MCP_AVAILABLE:
    try:
        from mcp import ClientSession  # noqa: F401
        from mcp.server.fastmcp import FastMCP
        from mcp.shared.memory import create_connected_server_and_client_session

        MEMORY_HELPER_AVAILABLE = True
    except ImportError:
        MEMORY_HELPER_AVAILABLE = False

if MEMORY_HELPER_AVAILABLE:
    server = FastMCP("SPARK MCP adapter test")

    @server.tool()
    def ping() -> str:
        """Return a stable test response."""
        return "pong"


@unittest.skipUnless(
    MCP_AVAILABLE and MEMORY_HELPER_AVAILABLE, "install SPARK's optional MCP extra"
)
class TestMcpSdkInProcess(unittest.IsolatedAsyncioTestCase):
    async def test_client_calls_in_process_server(self) -> None:
        async with create_connected_server_and_client_session(server) as client:
            result = await client.call_tool("ping", {})
        self.assertFalse(result.isError)
        self.assertTrue(any(getattr(item, "text", None) == "pong" for item in result.content))


if __name__ == "__main__":
    unittest.main()

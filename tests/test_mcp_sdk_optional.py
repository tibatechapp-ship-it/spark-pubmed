"""In-process protocol integration test for the optional MCP SDK v2."""
from __future__ import annotations

import unittest

from mcp import Client
from mcp.server import MCPServer

server = MCPServer("SPARK MCP adapter test")


@server.tool()
def ping() -> str:
    """Return a stable test response."""
    return "pong"


class TestMcpSdkInProcess(unittest.IsolatedAsyncioTestCase):
    async def test_client_calls_in_process_server(self) -> None:
        async with Client(server) as client:
            result = await client.call_tool("ping", {})
        self.assertFalse(result.isError)
        self.assertTrue(any(getattr(item, "text", None) == "pong" for item in result.content))


if __name__ == "__main__":
    unittest.main()

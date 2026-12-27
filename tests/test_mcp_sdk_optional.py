"""In-process protocol integration test for the optional MCP SDK.

The SDK itself is optional, but once ``mcp`` is installed the in-process
wiring must be healthy: a broken helper import must fail the suite loudly
instead of silently downgrading to a skip that keeps CI green. This matters
concretely: mcp 2.x renamed ``FastMCP`` to ``MCPServer`` and replaced the
memory session helper, which previously made this module skip silently on
Python 3.15 while CI stayed green.
"""
from __future__ import annotations

import unittest
from contextlib import asynccontextmanager
from importlib.util import find_spec

MCP_AVAILABLE = find_spec("mcp") is not None

_PING_DOC = "pong"


class _Wiring:
    """In-process server/client wiring for one installed SDK generation."""

    def __init__(self, kind: str, build_server, connect) -> None:
        self.kind = kind
        self.build_server = build_server
        self.connect = connect  # async CM: server -> client session


def _wiring_v1() -> _Wiring:
    from mcp.server.fastmcp import FastMCP
    from mcp.shared.memory import create_connected_server_and_client_session

    def build_server(name: str):
        server = FastMCP(name)

        @server.tool()
        def ping() -> str:
            """Return a stable test response."""
            return _PING_DOC

        return server

    return _Wiring("mcp-1.x", build_server, create_connected_server_and_client_session)


def _wiring_v2() -> _Wiring:
    from mcp.client._memory import InMemoryTransport
    from mcp.client.session import ClientSession
    from mcp.server.mcpserver import MCPServer

    def build_server(name: str):
        server = MCPServer(name)

        @server.tool()
        def ping() -> str:
            """Return a stable test response."""
            return _PING_DOC

        return server

    @asynccontextmanager
    async def connect(server):
        async with InMemoryTransport(server) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as client:
                await client.initialize()  # mcp 2.x wires no implicit handshake
                yield client

    return _Wiring("mcp-2.x", build_server, connect)


def _load_wiring() -> _Wiring:
    """Return the wiring for the installed SDK shape.

    Supports both SDK generations; raises ``ImportError`` naming both API
    shapes when neither imports, which the health test turns into a loud
    failure instead of a silent skip.
    """
    failures: list[str] = []
    for loader in (_wiring_v1, _wiring_v2):
        try:
            return loader()
        except ImportError as exc:
            failures.append(f"{loader.__name__}: {exc}")
    raise ImportError(
        "mcp is installed but neither supported in-process wiring imports: "
        + " | ".join(failures)
    )


def _wiring_available() -> bool:
    if not MCP_AVAILABLE:
        return False
    try:
        _load_wiring()
    except ImportError:
        return False
    return True


@unittest.skipUnless(MCP_AVAILABLE, "install SPARK's optional MCP extra")
class TestMcpSdkHelperHealth(unittest.TestCase):
    def test_in_process_wiring_imports_cleanly(self) -> None:
        try:
            wiring = _load_wiring()
        except ImportError as exc:
            self.fail(
                "the mcp SDK is installed but its in-process wiring import "
                f"failed; this must fail the suite instead of silently "
                f"skipping: {exc}"
            )
        self.assertIn(wiring.kind, {"mcp-1.x", "mcp-2.x"})


@unittest.skipUnless(MCP_AVAILABLE, "install SPARK's optional MCP extra")
class TestMcpSdkInProcess(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.wiring = _load_wiring()

    @unittest.skipUnless(_wiring_available(), "mcp SDK in-process wiring unavailable")
    async def test_client_calls_in_process_server(self) -> None:
        server = self.wiring.build_server("SPARK MCP adapter test")
        async with self.wiring.connect(server) as client:
            result = await client.call_tool("ping", {})
        # mcp 1.x names the flag isError, mcp 2.x is_error.
        is_error = getattr(result, "is_error", None)
        if is_error is None:
            is_error = getattr(result, "isError", False)
        self.assertFalse(is_error)
        self.assertTrue(
            any(getattr(item, "text", None) == "pong" for item in result.content)
        )


if __name__ == "__main__":
    unittest.main()

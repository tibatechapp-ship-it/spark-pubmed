"""Bind policy, authentication and resource limits of the read-only HTTP API."""
from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from spark import api_server
from spark.ingest import ingest_file

XML = b"""<?xml version="1.0"?>
<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID>123</PMID>
<Article><ArticleTitle>Heart failure treatment</ArticleTitle>
<Abstract><AbstractText>Patients received medical treatment.</AbstractText></Abstract>
</Article></MedlineCitation></PubmedArticle></PubmedArticleSet>"""


def _status(url: str, headers: dict[str, str] | None = None) -> tuple[int, dict]:
    request = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


class TestApiHardening(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        root = Path(self._tmp.name)
        self.source = root / "baseline.xml"
        self.source.write_bytes(XML)
        self.db = root / "index.db"
        ingest_file(self.source, self.db)
        self._servers: list = []

    def tearDown(self) -> None:
        for server in self._servers:
            server.shutdown()
            server.server_close()
        self._tmp.cleanup()

    def _start(self, **kwargs) -> str:
        server = api_server.create_server(self.db, host="127.0.0.1", port=0, **kwargs)
        self._servers.append(server)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        host, port = server.server_address[:2]
        return f"http://{host}:{port}"

    def test_loopback_classification(self) -> None:
        for host in ("127.0.0.1", "::1", "localhost"):
            self.assertTrue(api_server.is_loopback_host(host))
        for host in ("0.0.0.0", "192.168.1.5", "example.com"):
            self.assertFalse(api_server.is_loopback_host(host))

    def test_non_loopback_bind_is_refused_without_opt_in_and_token(self) -> None:
        with self.assertRaises(ValueError):
            api_server.create_server(self.db, host="0.0.0.0", port=0)
        with self.assertRaises(ValueError):
            api_server.create_server(
                self.db, host="0.0.0.0", port=0, allow_public_bind=True
            )

    def test_invalid_resource_limits_are_refused(self) -> None:
        for kwargs in (
            {"max_concurrent_requests": 0},
            {"rate_limit_per_minute": 0},
            {"request_timeout": 0},
        ):
            with self.assertRaises(ValueError):
                api_server.create_server(self.db, host="127.0.0.1", port=0, **kwargs)

    def test_bearer_token_is_required_when_configured(self) -> None:
        base = self._start(auth_token="s3cret-token")
        status, _ = _status(f"{base}/health")
        self.assertEqual(status, 200)
        status, _ = _status(f"{base}/v1/search?q=heart")
        self.assertEqual(status, 401)
        status, _ = _status(
            f"{base}/v1/search?q=heart", {"Authorization": "Bearer wrong"}
        )
        self.assertEqual(status, 401)
        status, body = _status(
            f"{base}/v1/search?q=heart", {"Authorization": "Bearer s3cret-token"}
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["count"], 1)

    def test_rate_limit_returns_429_with_retry_after(self) -> None:
        base = self._start(rate_limit_per_minute=2)
        self.assertEqual(_status(f"{base}/health")[0], 200)
        self.assertEqual(_status(f"{base}/health")[0], 200)
        self.assertEqual(_status(f"{base}/health")[0], 429)

    def test_overlong_query_is_rejected(self) -> None:
        base = self._start()
        status, body = _status(f"{base}/v1/search?q=" + "a" * (api_server.MAX_QUERY_CHARS + 1))
        self.assertEqual(status, 400)
        self.assertIn("at most", body["error"])

    def test_socket_timeout_is_applied_to_handlers(self) -> None:
        self._start(request_timeout=5.0)
        self.assertEqual(self._servers[-1].RequestHandlerClass.timeout, 5.0)
        self.assertTrue(self._servers[-1].daemon_threads)


if __name__ == "__main__":
    unittest.main()

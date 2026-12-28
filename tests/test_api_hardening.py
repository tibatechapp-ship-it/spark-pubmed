from __future__ import annotations

import http.client
import tempfile
import threading
import unittest
from pathlib import Path

from spark.api_server import create_server
from spark.ingest import initialize_database


class ApiHardeningTests(unittest.TestCase):
    def setUp(self) -> None:
        import sqlite3

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = Path(tmp.name) / "spark.db"
        connection = sqlite3.connect(self.db)
        initialize_database(connection)
        connection.commit()
        connection.close()

    def _get(self, path: str, host: str | None = None) -> tuple[int, str]:
        server = create_server(self.db, port=0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            client = http.client.HTTPConnection(*server.server_address[:2], timeout=5)
            client.request("GET", path, headers={"Host": host} if host else {})
            response = client.getresponse()
            return response.status, response.read().decode()
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def test_remote_bind_requires_opt_in(self) -> None:
        with self.assertRaises(ValueError):
            create_server(self.db, host="0.0.0.0", port=0)

    def test_foreign_host_header_is_rejected(self) -> None:
        self.assertEqual(self._get("/health", "evil.example")[0], 403)
        self.assertEqual(self._get("/health")[0], 200)

    def test_huge_integer_is_a_client_error(self) -> None:
        self.assertEqual(self._get("/v1/search?q=a&year_from=" + "9" * 30)[0], 400)

    def test_status_hides_database_path(self) -> None:
        self.assertNotIn(str(self.db.parent), self._get("/v1/status")[1])

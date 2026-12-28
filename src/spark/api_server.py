"""Zero-dependency read-only HTTP JSON API server for SPARK.

Binds strictly to ``127.0.0.1`` by default, enforces strict query validation
and bounded request bodies, uses read-only SQLite connections, and emits no
stack traces or wildcard CORS headers.
"""
from __future__ import annotations

import json
import re
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from spark import __version__
from spark.config import load_settings
from spark.doctor import run_doctor
from spark.provenance import verify_evidence
from spark.retrieval import fetch_document, search
from spark.snapshot_manager import SnapshotStore
from spark.update_coordinator import resolve_database

MAX_POST_BYTES = 64 * 1024
REQUEST_TIMEOUT_SECONDS = 10
MAX_CONCURRENT_REQUESTS = 32
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_DOC_PATH_RE = re.compile(r"^/v1/docs/([1-9]\d*)$")


class _BoundedServer(ThreadingHTTPServer):
    """Threading server that drops connections beyond a fixed concurrency."""

    def __init__(self, *args: Any) -> None:
        self._slots = threading.BoundedSemaphore(MAX_CONCURRENT_REQUESTS)
        super().__init__(*args)

    def process_request(self, request: Any, client_address: Any) -> None:
        if not self._slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._slots.release()
            raise

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._slots.release()


def _resolve_db_path(target: str | Path) -> Path:
    store_root = resolve_database(target)
    if store_root is None:
        path = Path(target)
        if not path.is_file():
            raise ValueError(f"database not found: {path}")
        return path
    active = SnapshotStore(store_root).active_path()
    if active is None:
        raise ValueError(f"snapshot store {store_root} has no active generation")
    return active


def _opt_int(params: dict[str, list[str]], key: str) -> int | None:
    raw = params.get(key, [""])[0].strip()
    if not raw:
        return None
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"query parameter {key!r} must be an integer") from exc
    if not -(2**63) <= value < 2**63:
        raise ValueError(f"query parameter {key!r} is out of range")
    return value


def _opt_str(params: dict[str, list[str]], key: str) -> str | None:
    raw = params.get(key, [""])[0].strip()
    return raw or None


def create_server(
    target: str | Path,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    allow_remote: bool = False,
) -> ThreadingHTTPServer:
    """Create a configured read-only SPARK HTTP server without starting it."""
    if host not in _LOOPBACK_HOSTS and not allow_remote:
        raise ValueError(
            "refusing a non-loopback bind without --allow-remote (the API has no authentication)"
        )
    settings = load_settings()
    raw_target = Path(target)
    # Fail fast on missing/uninitialized target.
    _resolve_db_path(raw_target)

    class _Handler(BaseHTTPRequestHandler):
        server_version = f"SPARK/{__version__}"
        sys_version = ""
        timeout = REQUEST_TIMEOUT_SECONDS

        def _host_allowed(self) -> bool:
            # DNS-rebinding guard; skipped only for an explicit remote bind.
            if allow_remote:
                return True
            try:
                name = urlparse("//" + self.headers.get("Host", "")).hostname
            except ValueError:
                name = None
            if name in _LOOPBACK_HOSTS:
                return True
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "untrusted Host header"})
            return False

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_json(self, status: HTTPStatus, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(int(status))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            if not self._host_allowed():
                return
            parsed = urlparse(self.path)
            path = parsed.path
            params = parse_qs(parsed.query, keep_blank_values=False)
            try:
                if path == "/health":
                    self._send_json(
                        HTTPStatus.OK,
                        {"status": "ok", "version": __version__},
                    )
                    return
                if path == "/ready":
                    db = _resolve_db_path(raw_target)
                    self._send_json(
                        HTTPStatus.OK,
                        {"status": "ready", "database": db.name},
                    )
                    return
                if path == "/v1/status":
                    report = run_doctor(raw_target, verify_integrity=False)
                    if report["database"]:
                        # Never expose filesystem locations over HTTP.
                        report["database"].pop("path", None)
                    report["issues"] = [
                        i.replace(str(raw_target), raw_target.name) for i in report["issues"]
                    ]
                    code = HTTPStatus.OK if report["ok"] else HTTPStatus.SERVICE_UNAVAILABLE
                    self._send_json(code, report)
                    return
                if path == "/v1/search":
                    query = _opt_str(params, "q")
                    if not query:
                        raise ValueError("query parameter 'q' is required")
                    limit = _opt_int(params, "limit")
                    if limit is None:
                        limit = settings.default_search_limit
                    match_mode = _opt_str(params, "match_mode")
                    mesh_expand = _opt_str(params, "mesh_expand") in {"1", "true", "yes"}
                    db = _resolve_db_path(raw_target)
                    hits = search(
                        db,
                        query,
                        limit,
                        mesh_expand=mesh_expand,
                        match_mode=match_mode,
                        year_from=_opt_int(params, "year_from"),
                        year_to=_opt_int(params, "year_to"),
                        language=_opt_str(params, "language"),
                        journal=_opt_str(params, "journal"),
                        pub_type=_opt_str(params, "pub_type"),
                    )
                    self._send_json(
                        HTTPStatus.OK,
                        {"query": query, "count": len(hits), "results": hits},
                    )
                    return
                match = _DOC_PATH_RE.match(path)
                if match:
                    pmid = match.group(1)
                    db = _resolve_db_path(raw_target)
                    doc = fetch_document(db, pmid)
                    if doc is None:
                        self._send_json(
                            HTTPStatus.NOT_FOUND,
                            {"error": f"document {pmid} not found"},
                        )
                        return
                    self._send_json(HTTPStatus.OK, doc)
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "endpoint not found"})
            except ValueError as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            except Exception:
                self._send_json(
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                    {"error": "internal server error"},
                )

        def do_POST(self) -> None:  # noqa: N802
            if not self._host_allowed():
                return
            parsed = urlparse(self.path)
            if parsed.path != "/v1/verify-evidence":
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "endpoint not found"})
                return
            length_raw = self.headers.get("Content-Length", "0")
            try:
                length = int(length_raw)
            except ValueError:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid Content-Length"})
                return
            if length <= 0 or length > MAX_POST_BYTES:
                self._send_json(
                    HTTPStatus.REQUEST_ENTITY_TOO_LARGE
                    if length > MAX_POST_BYTES
                    else HTTPStatus.BAD_REQUEST,
                    {"error": f"request body must be between 1 and {MAX_POST_BYTES} bytes"},
                )
                return
            try:
                payload = json.loads(self.rfile.read(length).decode("utf-8"))
                if not isinstance(payload, dict):
                    raise ValueError("JSON body must be an object")
                pmid = payload.get("pmid")
                quote = payload.get("quote")
                field = payload.get("field", "abstract")
                if not isinstance(pmid, str) or not isinstance(quote, str):
                    raise ValueError("'pmid' and 'quote' must be strings")
                if field not in {"abstract", "title", "any"}:
                    raise ValueError("'field' must be 'abstract', 'title', or 'any'")
                db = _resolve_db_path(raw_target)
                result = verify_evidence(db, pmid, quote, field=field)
                self._send_json(HTTPStatus.OK, result)
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            except Exception:
                self._send_json(
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                    {"error": "internal server error"},
                )

        def do_PUT(self) -> None:  # noqa: N802
            self._send_json(
                HTTPStatus.METHOD_NOT_ALLOWED,
                {"error": "SPARK API server is read-only"},
            )

        def do_DELETE(self) -> None:  # noqa: N802
            self._send_json(
                HTTPStatus.METHOD_NOT_ALLOWED,
                {"error": "SPARK API server is read-only"},
            )

    return _BoundedServer((host, port), _Handler)


def serve(
    target: str | Path,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    allow_remote: bool = False,
) -> None:
    """Run the read-only HTTP JSON API server until interrupted."""
    server = create_server(target, host=host, port=port, allow_remote=allow_remote)
    try:
        server.serve_forever()
    finally:
        server.server_close()

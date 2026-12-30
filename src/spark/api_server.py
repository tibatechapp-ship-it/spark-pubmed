"""Zero-dependency read-only HTTP JSON API server for SPARK.

Binds strictly to loopback by default and refuses any non-loopback bind unless
the operator explicitly opts in *and* supplies a bearer token. Requests are
rate-limited per client, served by a bounded worker pool with socket timeouts,
validated strictly, and answered from read-only SQLite connections without
stack traces or wildcard CORS headers.
"""
from __future__ import annotations

import hmac
import ipaddress
import json
import re
import threading
import time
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
MAX_QUERY_CHARS = 4096
DEFAULT_REQUEST_TIMEOUT = 30.0
DEFAULT_MAX_CONCURRENT_REQUESTS = 16
DEFAULT_RATE_LIMIT_PER_MINUTE = 600
_DOC_PATH_RE = re.compile(r"^/v1/docs/([1-9]\d*)$")


def is_loopback_host(host: str) -> bool:
    """True when ``host`` is reachable only from the local machine."""
    if host.strip().lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class _RateLimiter:
    """Fixed-window per-client counter; deterministic and dependency-free."""

    def __init__(self, per_minute: int) -> None:
        self._per_minute = per_minute
        self._lock = threading.Lock()
        self._hits: dict[str, tuple[int, int]] = {}

    def allow(self, client: str) -> bool:
        window = int(time.monotonic() // 60)
        with self._lock:
            seen_window, count = self._hits.get(client, (window, 0))
            if seen_window != window:
                seen_window, count = window, 0
            count += 1
            self._hits[client] = (seen_window, count)
            if len(self._hits) > 4096:
                self._hits = {
                    key: value for key, value in self._hits.items() if value[0] == window
                }
                if len(self._hits) > 4096:
                    # Bound memory even under distributed bursts within one window.
                    excess = len(self._hits) - 4096
                    for key in list(self._hits)[:excess]:
                        del self._hits[key]
            return count <= self._per_minute


class _SparkHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 64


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
        return int(raw)
    except ValueError as exc:
        raise ValueError(f"query parameter {key!r} must be an integer") from exc


def _opt_str(params: dict[str, list[str]], key: str) -> str | None:
    raw = params.get(key, [""])[0].strip()
    return raw or None


def create_server(
    target: str | Path,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    auth_token: str | None = None,
    allow_public_bind: bool = False,
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
    max_concurrent_requests: int = DEFAULT_MAX_CONCURRENT_REQUESTS,
    rate_limit_per_minute: int = DEFAULT_RATE_LIMIT_PER_MINUTE,
) -> ThreadingHTTPServer:
    """Create a configured read-only SPARK HTTP server without starting it."""
    settings = load_settings()
    raw_target = Path(target)
    if max_concurrent_requests < 1:
        raise ValueError("max_concurrent_requests must be at least 1")
    if rate_limit_per_minute < 1:
        raise ValueError("rate_limit_per_minute must be at least 1")
    if request_timeout <= 0:
        raise ValueError("request_timeout must be positive")
    if not is_loopback_host(host):
        if not allow_public_bind:
            raise ValueError(
                f"refusing to bind non-loopback host {host!r}; pass allow_public_bind=True "
                "together with an auth token to expose the API deliberately"
            )
        if not auth_token:
            raise ValueError("a non-loopback bind requires an auth token")
    # Fail fast on missing/uninitialized target.
    _resolve_db_path(raw_target)

    limiter = _RateLimiter(rate_limit_per_minute)
    slots = threading.BoundedSemaphore(max_concurrent_requests)

    class _Handler(BaseHTTPRequestHandler):
        server_version = f"SPARK/{__version__}"
        sys_version = ""
        timeout = request_timeout

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def handle(self) -> None:
            if not slots.acquire(blocking=False):
                self._send_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {"error": "server is at its concurrency limit; retry shortly"},
                    {"Retry-After": "1"},
                )
                self.close_connection = True
                return
            try:
                super().handle()
            finally:
                slots.release()

        def _guard(self) -> bool:
            """Apply rate limiting and bearer authentication; reply on failure."""
            client = self.client_address[0] if self.client_address else "unknown"
            if not limiter.allow(client):
                self._send_json(
                    HTTPStatus.TOO_MANY_REQUESTS,
                    {"error": "rate limit exceeded"},
                    {"Retry-After": "60"},
                )
                return False
            if auth_token is None:
                return True
            header = self.headers.get("Authorization", "")
            supplied = header[7:] if header.startswith("Bearer ") else ""
            # Constant-time comparison on UTF-8 bytes (handles non-ASCII tokens safely).
            if not supplied or not hmac.compare_digest(
                supplied.encode("utf-8"), auth_token.encode("utf-8")
            ):
                self._send_json(
                    HTTPStatus.UNAUTHORIZED,
                    {"error": "a valid bearer token is required"},
                    {"WWW-Authenticate": 'Bearer realm="spark"'},
                )
                return False
            return True

        def _send_json(
            self,
            status: HTTPStatus,
            payload: dict[str, Any],
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(int(status))
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Cache-Control", "no-store")
            for key, value in (extra_headers or {}).items():
                self.send_header(key, value)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:  # noqa: N802
            parsed = urlparse(self.path)
            path = parsed.path
            params = parse_qs(parsed.query, keep_blank_values=False)
            try:
                if path == "/health":
                    # Liveness stays unauthenticated for container probes.
                    client = self.client_address[0] if self.client_address else "unknown"
                    if not limiter.allow(client):
                        self._send_json(
                            HTTPStatus.TOO_MANY_REQUESTS,
                            {"error": "rate limit exceeded"},
                            {"Retry-After": "60"},
                        )
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        {"status": "ok", "version": __version__},
                    )
                    return
                if not self._guard():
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
                    code = HTTPStatus.OK if report["ok"] else HTTPStatus.SERVICE_UNAVAILABLE
                    self._send_json(code, report)
                    return
                if path == "/v1/search":
                    query = _opt_str(params, "q")
                    if not query:
                        raise ValueError("query parameter 'q' is required")
                    if len(query) > MAX_QUERY_CHARS:
                        raise ValueError(
                            f"query parameter 'q' must be at most {MAX_QUERY_CHARS} characters"
                        )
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
            parsed = urlparse(self.path)
            if parsed.path != "/v1/verify-evidence":
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "endpoint not found"})
                return
            if not self._guard():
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

    return _SparkHTTPServer((host, port), _Handler)


def serve(
    target: str | Path,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    auth_token: str | None = None,
    allow_public_bind: bool = False,
    request_timeout: float = DEFAULT_REQUEST_TIMEOUT,
    max_concurrent_requests: int = DEFAULT_MAX_CONCURRENT_REQUESTS,
    rate_limit_per_minute: int = DEFAULT_RATE_LIMIT_PER_MINUTE,
) -> None:
    """Run the read-only HTTP JSON API server until interrupted."""
    server = create_server(
        target,
        host=host,
        port=port,
        auth_token=auth_token,
        allow_public_bind=allow_public_bind,
        request_timeout=request_timeout,
        max_concurrent_requests=max_concurrent_requests,
        rate_limit_per_minute=rate_limit_per_minute,
    )
    try:
        server.serve_forever()
    finally:
        server.server_close()

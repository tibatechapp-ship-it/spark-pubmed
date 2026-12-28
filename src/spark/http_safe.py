"""Origin-pinned HTTP transport for SPARK's trusted metadata endpoints.

Every redirect is validated before its target is contacted. DNS answers are
validated and the selected numeric address is used for the socket connection,
so a second DNS lookup cannot rebind the hostname between validation and use.
TLS still verifies the original hostname through SNI and certificate checking.
"""
from __future__ import annotations

import http.client
import ipaddress
import socket
import ssl
import urllib.parse
import urllib.request


class UnsafeRedirectError(ValueError):
    """A URL or resolved endpoint failed validation before connection."""


def assert_trusted_https_url(
    url: str, trusted_host: str, *, allow_http: bool = False
) -> urllib.parse.ParseResult:
    """Validate scheme, host and user-info before resolving or connecting."""
    parsed = urllib.parse.urlparse(url)
    scheme_ok = parsed.scheme == "https" or (allow_http and parsed.scheme == "http")
    if not scheme_ok:
        raise UnsafeRedirectError(
            f"URL must use HTTPS for trusted host {trusted_host!r}"
        )
    if parsed.username is not None or parsed.password is not None:
        raise UnsafeRedirectError("URL must not embed user information")
    hostname = (parsed.hostname or "").rstrip(".").lower()
    if not hostname or hostname != trusted_host.rstrip(".").lower():
        raise UnsafeRedirectError(
            f"host {hostname!r} is outside the trusted origin {trusted_host!r}"
        )
    try:
        port = parsed.port
    except ValueError as exc:
        raise UnsafeRedirectError("URL contains an invalid port") from exc
    if port is not None and not 1 <= port <= 65535:
        raise UnsafeRedirectError("URL port is outside the valid range")
    return parsed


def _validated_addresses(hostname: str, port: int, *, allow_private: bool):
    """Resolve once, validate every answer, and return socket addresses to pin."""
    try:
        infos = socket.getaddrinfo(
            hostname, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP
        )
    except OSError as exc:
        raise UnsafeRedirectError(f"DNS resolution failed for {hostname!r}") from exc
    if not infos:
        raise UnsafeRedirectError(f"no addresses resolved for {hostname!r}")
    addresses = []
    for family, socktype, proto, _canonname, sockaddr in infos:
        address = ipaddress.ip_address(str(sockaddr[0]).split("%", 1)[0])
        mapped = address.ipv4_mapped if isinstance(address, ipaddress.IPv6Address) else None
        effective = mapped if mapped is not None else address
        if not allow_private and not effective.is_global:
            raise UnsafeRedirectError(
                f"host {hostname!r} resolves to a non-public address ({address})"
            )
        addresses.append((family, socktype, proto, sockaddr))
    return addresses


def assert_no_private_addresses(hostname: str) -> None:
    """Compatibility helper: fail closed unless every DNS answer is globally routable."""
    _validated_addresses(hostname, 443, allow_private=False)


class _PinnedHTTPConnection(http.client.HTTPConnection):
    def __init__(self, host: str, port: int, address, timeout: float):
        super().__init__(host, port=port, timeout=timeout)
        self._validated_address = address

    def connect(self) -> None:
        family, socktype, proto, sockaddr = self._validated_address
        sock = socket.socket(family, socktype, proto)
        try:
            sock.settimeout(self.timeout)
            sock.connect(sockaddr)
        except BaseException:
            sock.close()
            raise
        self.sock = sock


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host: str, port: int, address, timeout: float):
        super().__init__(host, port=port, timeout=timeout, context=ssl.create_default_context())
        self._validated_address = address

    def connect(self) -> None:
        family, socktype, proto, sockaddr = self._validated_address
        raw = socket.socket(family, socktype, proto)
        try:
            raw.settimeout(self.timeout)
            raw.connect(sockaddr)
            # Use the original DNS hostname for SNI and certificate validation.
            self.sock = self._context.wrap_socket(  # type: ignore[attr-defined]
                raw, server_hostname=self.host
            )
        except BaseException:
            raw.close()
            raise


class _SafeResponse:
    """Small response adapter preserving the API used by SPARK callers."""

    def __init__(self, connection, response, url: str):
        self._connection = connection
        self._response = response
        self._url = url
        self.status = response.status
        self.headers = response.headers

    def read(self, amount: int = -1) -> bytes:
        return self._response.read(amount)

    def geturl(self) -> str:
        return self._url

    def close(self) -> None:
        try:
            self._response.close()
        finally:
            self._connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()


def _request_pinned(
    parsed: urllib.parse.ParseResult,
    *,
    timeout: float,
    headers: dict[str, str],
    allow_private_addresses: bool,
) -> _SafeResponse:
    scheme = parsed.scheme
    port = parsed.port or (443 if scheme == "https" else 80)
    if scheme == "https" and port != 443 and not allow_private_addresses:
        raise UnsafeRedirectError("only HTTPS port 443 is allowed")
    if scheme == "http" and not allow_private_addresses:
        raise UnsafeRedirectError("cleartext HTTP is not allowed")
    addresses = _validated_addresses(
        parsed.hostname or "", port, allow_private=allow_private_addresses
    )
    last_error = None
    for address in addresses:
        connection: http.client.HTTPConnection
        if scheme == "https":
            connection = _PinnedHTTPSConnection(parsed.hostname or "", port, address, timeout)
        else:
            connection = _PinnedHTTPConnection(parsed.hostname or "", port, address, timeout)
        try:
            target = urllib.parse.urlunsplit(("", "", parsed.path or "/", parsed.query, ""))
            connection.request("GET", target, headers=headers)
            response = connection.getresponse()
            return _SafeResponse(connection, response, parsed.geturl())
        except OSError as exc:
            last_error = exc
            connection.close()
    raise OSError(f"could not connect to validated addresses for {parsed.hostname}") from last_error


def safe_open(
    url: str,
    *,
    trusted_host: str,
    timeout: float,
    headers: dict[str, str] | None = None,
    allow_http: bool = False,
    allow_private_addresses: bool = False,
):
    """Open a trusted-origin URL with DNS pinning and pre-contact redirect checks."""
    current = url
    request_headers = dict(headers or {})
    for redirect_count in range(6):
        parsed = assert_trusted_https_url(
            current, trusted_host, allow_http=allow_http
        )
        response = _request_pinned(
            parsed,
            timeout=timeout,
            headers=request_headers,
            allow_private_addresses=allow_private_addresses,
        )
        if response.status not in {301, 302, 303, 307, 308}:
            return response
        location = response.headers.get("Location")
        response.close()
        if not location:
            raise UnsafeRedirectError("redirect response did not include a Location")
        if redirect_count == 5:
            raise UnsafeRedirectError("too many redirects")
        # Resolve relative redirects, then validate the next origin before contact.
        current = urllib.parse.urljoin(current, location)
        assert_trusted_https_url(current, trusted_host, allow_http=allow_http)
    raise UnsafeRedirectError("too many redirects")

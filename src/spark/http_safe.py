"""Hardened HTTP plumbing shared by SPARK's network-facing modules.

The safe opener validates the initial URL and every redirect target against
the trusted origin *before* a connection is attempted, so an attacker-controlled
hop never receives a request. Public DNS resolution is also asserted for the
trusted host, so loopback, link-local and private network targets fail closed
instead of being contacted.
"""
from __future__ import annotations

import ipaddress
import socket
import urllib.parse
import urllib.request


class UnsafeRedirectError(ValueError):
    """A URL failed validation before any connection was attempted."""


def assert_trusted_https_url(
    url: str, trusted_host: str, *, allow_http: bool = False
) -> urllib.parse.ParseResult:
    """Validate scheme, origin and absence of user info before connecting."""
    parsed = urllib.parse.urlparse(url)
    scheme_ok = parsed.scheme == "https" or (allow_http and parsed.scheme == "http")
    if not scheme_ok:
        raise UnsafeRedirectError(
            f"URL must use HTTPS for trusted host {trusted_host!r}"
        )
    if parsed.username is not None or parsed.password is not None:
        raise UnsafeRedirectError("URL must not embed user information")
    hostname = (parsed.hostname or "").lower()
    if hostname != trusted_host.lower():
        raise UnsafeRedirectError(
            f"host {hostname!r} is outside the trusted origin {trusted_host!r}"
        )
    return parsed


def assert_no_private_addresses(hostname: str) -> None:
    """Fail closed unless every resolved address for ``hostname`` is public."""
    infos = socket.getaddrinfo(hostname, None)
    if not infos:
        raise UnsafeRedirectError(f"no addresses resolved for {hostname!r}")
    for info in infos:
        address = ipaddress.ip_address(info[4][0])
        if (
            address.is_private
            or address.is_loopback
            or address.is_link_local
            or address.is_reserved
            or address.is_multicast
            or address.is_unspecified
        ):
            raise UnsafeRedirectError(
                f"host {hostname!r} resolves to a non-public address ({address})"
            )


class _ValidatedRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Follow redirects only after the next hop passes origin validation."""

    def __init__(self, trusted_host: str, *, allow_http: bool = False) -> None:
        self._trusted_host = trusted_host
        self._allow_http = allow_http

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        assert_trusted_https_url(
            newurl, self._trusted_host, allow_http=self._allow_http
        )
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def safe_open(
    url: str,
    *,
    trusted_host: str,
    timeout: float,
    headers: dict[str, str] | None = None,
    allow_http: bool = False,
    allow_private_addresses: bool = False,
):
    """Open ``url`` with pre-connection validation of origin and redirects.

    Redirect targets are checked against ``trusted_host`` before being
    followed, so no request ever reaches an unvalidated host. The response
    object still supports the final-URL re-check as defense in depth.
    """
    parsed = assert_trusted_https_url(url, trusted_host, allow_http=allow_http)
    if not allow_private_addresses:
        assert_no_private_addresses(parsed.hostname or trusted_host)
    request = urllib.request.Request(url, headers=headers or {})
    opener = urllib.request.build_opener(
        _ValidatedRedirectHandler(trusted_host, allow_http=allow_http)
    )
    return opener.open(request, timeout=timeout)

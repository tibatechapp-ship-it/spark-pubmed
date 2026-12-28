"""Fail-closed XML prolog guard against entity-expansion attacks.

``xml.etree.ElementTree`` expands internal general entities, so a hostile or
corrupt source can amplify a few kilobytes into gigabytes of memory ("billion
laughs") long before any decompression cap applies. SPARK inspects the prolog
*before* the parser sees it and refuses any internal DTD subset that declares
entities (general and parameter), while still accepting the public external
``DOCTYPE`` shipped by NLM in PubMed and MeSH releases.

The guard is byte-preserving: it never rewrites, re-encodes or drops payload
bytes, so source fingerprints and downstream parsing are unchanged.

Wiring contract: every XML ingestion entry point must wrap its stream in
:func:`guard` before a parser sees it — ``open_xml`` (used by ``spark ingest``,
``spark update``, ``mesh-ingest``), the legacy ``ingest_file`` stream chain,
and every caller-supplied coordinator stream. Tests pin this contract for all
paths.
"""
from __future__ import annotations

import codecs
from typing import BinaryIO

MAX_PROLOG_BYTES = 1024 * 1024
_READ_CHUNK = 64 * 1024


class EntityDeclarationError(ValueError):
    """Raised when an XML prolog is unsafe or cannot be verified."""


def _encoding_of(prefix: bytes) -> str:
    if prefix.startswith((b"\xff\xfe", b"\xfe\xff")):
        return "utf-16"
    if prefix.startswith(b"\xef\xbb\xbf"):
        return "utf-8-sig"
    if b"\x00" in prefix[:4]:
        raise EntityDeclarationError(
            "unsupported XML encoding: the prolog must be ASCII-compatible (UTF-8)"
        )
    return "utf-8"


def _prolog_verified(text: str) -> bool:
    """True once the root start tag is reached safely; False if undecided."""
    i = 0
    n = len(text)
    while i < n:
        while i < n and text[i].isspace():
            i += 1
        if i >= n:
            return False
        if text[i] != "<":
            return True
        if text.startswith("<?", i):
            end = text.find("?>", i + 2)
            if end == -1:
                return False
            i = end + 2
            continue
        if text.startswith("<!--", i):
            end = text.find("-->", i + 4)
            if end == -1:
                return False
            i = end + 3
            continue
        if text.startswith("<!DOCTYPE", i):
            j = i + len("<!DOCTYPE")
            in_subset = False
            quote = ""
            closed = False
            while j < n:
                char = text[j]
                if quote:
                    if char == quote:
                        quote = ""
                elif char in "\"'":
                    quote = char
                elif char == "[":
                    in_subset = True
                elif char == "]":
                    in_subset = False
                elif in_subset and text.startswith("<!ENTITY", j):
                    raise EntityDeclarationError(
                        "XML entity declarations are rejected: internal DTD entities "
                        "enable entity-expansion (billion laughs) attacks"
                    )
                elif char == ">" and not in_subset:
                    closed = True
                    break
                j += 1
            if not closed:
                return False
            i = j + 1
            continue
        if text.startswith("<!", i):
            raise EntityDeclarationError(
                "unsupported declaration in the XML prolog; refusing to parse"
            )
        return True
    return False


class PrologGuardStream:
    """Byte-preserving wrapper that verifies the prolog before parsing.

    The byte cap is checked *after* every chunk is appended, so a prolog
    cannot exceed ``max_prolog_bytes`` even when the root start tag lands
    inside the same read chunk that pushes the buffer past the limit (the
    off-by-one failure mode of a check placed before the append).
    """

    def __init__(self, stream: BinaryIO, max_prolog_bytes: int = MAX_PROLOG_BYTES) -> None:
        self._stream = stream
        self._cap = max_prolog_bytes
        self._buf = b""
        self._text = ""
        self._decoder: codecs.IncrementalDecoder | None = None
        self._resolved = False

    def _resolve(self) -> None:
        while not self._resolved:
            chunk = self._stream.read(_READ_CHUNK)
            if not chunk:
                # EOF before the root element started: a truncated prolog can
                # never be verified, so refuse instead of passing it through.
                raise EntityDeclarationError(
                    "XML input ended before the root element started: "
                    "truncated or malformed prolog"
                )
            self._buf += chunk
            if len(self._buf) > self._cap:
                raise EntityDeclarationError(
                    "XML prolog exceeded the safety limit of "
                    f"{self._cap} bytes before the root element started"
                )
            if self._decoder is None and len(self._buf) >= 4:
                self._decoder = codecs.getincrementaldecoder(_encoding_of(self._buf[:4]))()
            if self._decoder is not None:
                self._text += self._decoder.decode(chunk, False)
                if _prolog_verified(self._text):
                    self._resolved = True

    def read(self, size: int = -1) -> bytes:
        if not self._resolved:
            self._resolve()
        if self._buf:
            if size is None or size < 0:
                out, self._buf = self._buf, b""
            else:
                out, self._buf = self._buf[:size], self._buf[size:]
            return out
        return self._stream.read(size)

    def close(self) -> None:
        self._stream.close()

    def __enter__(self) -> PrologGuardStream:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


def guard(stream: BinaryIO, max_prolog_bytes: int = MAX_PROLOG_BYTES) -> PrologGuardStream:
    """Wrap ``stream`` so entity-expansion prologs fail closed before parsing."""
    return PrologGuardStream(stream, max_prolog_bytes)

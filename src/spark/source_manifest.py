"""Identity verification for PubMed source files.

Intake treats every file as untrusted until its identity is established:
the SHA-256 digest and byte size are computed from the bytes on disk and
the release year and sequence number are parsed from the NLM file name
(``pubmed25n0001.xml.gz`` baselines, ``pubmed25in0001.xml.gz`` updates).
The resulting manifest is the only input the update coordinator trusts;
unparseable names, repeated content and sequence gaps are reported before
any record is touched.
"""
from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from pathlib import Path

from spark.provenance import sha256_file

BASELINE = "baseline"
UPDATE = "update"

_BASELINE_NAME = re.compile(r"^pubmed(\d{2})n(\d{4})\.xml(\.gz)?$")
_UPDATE_NAME = re.compile(r"^pubmed(\d{2})in(\d{4})\.xml(\.gz)?$")


@dataclass(frozen=True)
class SourceFile:
    """A verified source file: bytes on disk plus its parsed identity."""

    path: str
    filename: str
    kind: str
    release: str
    sequence: int
    sha256: str
    size_bytes: int

    @property
    def order_key(self) -> tuple[str, int, int]:
        """Chronological order: release ascending, baseline before updates."""
        return (self.release, 0 if self.kind == BASELINE else 1, self.sequence)


def parse_pubmed_filename(filename: str) -> tuple[str, str, int]:
    """Return ``(kind, release, sequence)`` for an NLM file name."""
    for pattern, kind in ((_BASELINE_NAME, BASELINE), (_UPDATE_NAME, UPDATE)):
        match = pattern.match(filename)
        if match:
            return kind, match.group(1), int(match.group(2))
    raise ValueError(f"unrecognized PubMed file name: {filename}")


@dataclass(frozen=True)
class SourceManifest:
    """The intake result: verified files plus every anomaly found on arrival."""

    files: tuple[SourceFile, ...]
    rejected: tuple[tuple[str, str], ...]
    duplicates: tuple[tuple[str, str], ...]
    sequence_gaps: tuple[str, ...]

    def as_dict(self) -> dict[str, object]:
        return {
            "files": [asdict(source) for source in self.files],
            "rejected": [list(entry) for entry in self.rejected],
            "duplicates": [list(entry) for entry in self.duplicates],
            "sequence_gaps": list(self.sequence_gaps),
        }


def _sequence_gaps(files: list[SourceFile]) -> list[str]:
    grouped: dict[tuple[str, str], list[int]] = {}
    for source in files:
        grouped.setdefault((source.kind, source.release), []).append(source.sequence)
    gaps: list[str] = []
    for (kind, release), sequences in sorted(grouped.items()):
        expected = 1
        for sequence in sorted(sequences):
            if sequence != expected:
                gaps.append(
                    f"{kind} release {release}: found {sequence}, expected {expected}"
                )
            expected = sequence + 1
    return gaps


def build_source_manifest(paths: Iterable[str | Path]) -> SourceManifest:
    """Hash and identify every input path, sorted into canonical feed order."""
    files: list[SourceFile] = []
    rejected: list[tuple[str, str]] = []
    duplicates: list[tuple[str, str]] = []
    seen_digests: dict[str, str] = {}
    for entry in paths:
        path = Path(entry)
        if not path.is_file():
            rejected.append((path.name, "missing or unreadable file"))
            continue
        try:
            kind, release, sequence = parse_pubmed_filename(path.name)
        except ValueError as exc:
            rejected.append((path.name, str(exc)))
            continue
        digest = sha256_file(path)
        first_name = seen_digests.get(digest)
        if first_name is not None:
            duplicates.append((path.name, f"identical content to {first_name}"))
            continue
        seen_digests[digest] = path.name
        files.append(
            SourceFile(
                path=str(path),
                filename=path.name,
                kind=kind,
                release=release,
                sequence=sequence,
                sha256=digest,
                size_bytes=path.stat().st_size,
            )
        )
    files.sort(key=lambda source: source.order_key)
    return SourceManifest(
        files=tuple(files),
        rejected=tuple(rejected),
        duplicates=tuple(duplicates),
        sequence_gaps=tuple(_sequence_gaps(files)),
    )

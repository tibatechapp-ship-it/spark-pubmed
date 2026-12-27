"""Identity verification for PubMed source files.

Intake treats every file as untrusted until its identity is established:
the SHA-256 digest and byte size are computed from the bytes on disk and
the release year and sequence number are parsed from the NLM file name.
Two naming schemes exist. Legacy releases pair a ``pubmed25n0001`` style
baseline with ``pubmed25in0001`` style updates. Starting with the 2026
release the daily updates continue the baseline numbering instead: the
official NLM README (baseline/README.txt, last updated 2026-01-30) states
that the 2026 baseline consists of ``pubmed26n0001.xml`` through
``pubmed26n1334.xml`` and that ``pubmed26n1335.xml`` is the first update
file. Releases using continuation numbering are registered in
``UPDATE_START_SEQUENCES``; the map is a parameter everywhere so tests and
future releases can extend it without touching module state.

When the official ``.md5`` sidecar shipped by NLM sits next to a file it
is verified as well: a mismatch rejects the file before any record is
touched, while an absent sidecar only means the official cross-check was
unavailable (SHA-256 identity and journaling still apply).

The resulting manifest is the only input the update coordinator trusts;
unparseable names, repeated content and sequence gaps are reported before
any record is touched.
"""
from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from pathlib import Path

from spark.provenance import md5_file, sha256_file

BASELINE = "baseline"
UPDATE = "update"

_BASELINE_NAME = re.compile(r"^pubmed(\d{2})n(\d{4})\.xml(\.gz)?$")
_UPDATE_NAME = re.compile(r"^pubmed(\d{2})in(\d{4})\.xml(\.gz)?$")

# release (YY) -> first update-file sequence under continuation numbering
UPDATE_START_SEQUENCES: dict[str, int] = {"26": 1335}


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
    naming: str = "n"
    md5_ok: bool | None = None
    md5_expected: str | None = None

    @property
    def order_key(self) -> tuple[str, int, int]:
        """Chronological order: release ascending, baseline before updates."""
        return (self.release, 0 if self.kind == BASELINE else 1, self.sequence)


def _parse_filename(
    filename: str, update_starts: dict[str, int]
) -> tuple[str, str, int, str]:
    """Return ``(kind, release, sequence, naming)`` for an NLM file name."""
    match = _BASELINE_NAME.match(filename)
    if match:
        release, sequence = match.group(1), int(match.group(2))
        kind = (
            UPDATE
            if release in update_starts and sequence >= update_starts[release]
            else BASELINE
        )
        return kind, release, sequence, "n"
    match = _UPDATE_NAME.match(filename)
    if match:
        return UPDATE, match.group(1), int(match.group(2)), "in"
    raise ValueError(f"unrecognized PubMed file name: {filename}")


def parse_pubmed_filename(
    filename: str, update_starts: dict[str, int] | None = None
) -> tuple[str, str, int]:
    """Return ``(kind, release, sequence)`` for an NLM file name."""
    if update_starts is None:
        update_starts = UPDATE_START_SEQUENCES
    kind, release, sequence, _ = _parse_filename(filename, update_starts)
    return kind, release, sequence


def first_sequence(
    kind: str,
    release: str,
    naming: str = "n",
    update_starts: dict[str, int] | None = None,
) -> int:
    """First legal sequence number of one ``(kind, release)`` feed group.

    Legacy ``in``-style updates and baselines start at 1; continuation
    numbering starts at the release's registered boundary.
    """
    if update_starts is None:
        update_starts = UPDATE_START_SEQUENCES
    if kind == UPDATE and naming == "n":
        return update_starts.get(release, 1)
    return 1


@dataclass(frozen=True)
class SourceManifest:
    """The intake result: verified files plus every anomaly found on arrival."""

    files: tuple[SourceFile, ...]
    rejected: tuple[tuple[str, str], ...]
    duplicates: tuple[tuple[str, str], ...]
    sequence_gaps: tuple[str, ...]
    update_starts: dict[str, int] = field(
        default_factory=lambda: dict(UPDATE_START_SEQUENCES)
    )

    def as_dict(self) -> dict[str, object]:
        return {
            "files": [asdict(source) for source in self.files],
            "rejected": [list(entry) for entry in self.rejected],
            "duplicates": [list(entry) for entry in self.duplicates],
            "sequence_gaps": list(self.sequence_gaps),
            "update_starts": dict(self.update_starts),
        }


def _sequence_gaps(
    files: list[SourceFile], update_starts: dict[str, int]
) -> list[str]:
    grouped: dict[tuple[str, str], list[SourceFile]] = {}
    for source in files:
        grouped.setdefault((source.kind, source.release), []).append(source)
    gaps: list[str] = []
    for (kind, release), members in sorted(grouped.items()):
        sequences = sorted(member.sequence for member in members)
        if kind == UPDATE and members[0].naming == "n" and release not in update_starts:
            expected = sequences[0]  # unregistered release: detect internal gaps only
        else:
            expected = first_sequence(
                kind, release, members[0].naming, update_starts
            )
        for sequence in sequences:
            if sequence != expected:
                gaps.append(
                    f"{kind} release {release}: found {sequence}, expected {expected}"
                )
            expected = sequence + 1
    return gaps


def _md5_sidecar(path: Path) -> tuple[str, str] | None:
    """Parse an ``md5sum`` style sidecar; return ``(hexdigest, filename)``.

    A sidecar that exists but is unreadable, empty or malformed fails closed
    with ``ValueError``: an unusable official cross-check must never be
    mistaken for an absent one. ``None`` means no usable sidecar entry was
    found for a well-formed sidecar (for example one naming another file).
    """
    try:
        text = path.read_text(encoding="utf-8", errors="replace").strip()
    except OSError as exc:
        raise ValueError(f"official md5 sidecar {path.name} exists but is unreadable") from exc
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 1)
        if len(parts) == 2 and re.fullmatch(r"[0-9a-fA-F]{32}", parts[0]):
            return parts[0].lower(), parts[1].lstrip("*").strip()
        raise ValueError(
            f"official md5 sidecar {path.name} is malformed; refusing to ingest "
            "with an unusable official cross-check"
        )
    raise ValueError(f"official md5 sidecar {path.name} is empty; refusing to ingest")


def build_source_manifest(
    paths: Iterable[str | Path],
    update_starts: dict[str, int] | None = None,
    verify_md5: bool = True,
) -> SourceManifest:
    """Hash and identify every input path, sorted into canonical feed order."""
    if update_starts is None:
        update_starts = UPDATE_START_SEQUENCES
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
            kind, release, sequence, naming = _parse_filename(path.name, update_starts)
        except ValueError as exc:
            rejected.append((path.name, str(exc)))
            continue
        digest = sha256_file(path)
        first_name = seen_digests.get(digest)
        if first_name is not None:
            duplicates.append((path.name, f"identical content to {first_name}"))
            continue
        seen_digests[digest] = path.name
        md5_ok: bool | None = None
        md5_expected: str | None = None
        if verify_md5:
            sidecar_path = path.with_name(path.name + ".md5")
            if sidecar_path.is_file():
                try:
                    sidecar = _md5_sidecar(sidecar_path)
                except ValueError as exc:
                    rejected.append((path.name, str(exc)))
                    continue
                if sidecar is not None and sidecar[1] == path.name:
                    md5_expected = sidecar[0]
                    computed = md5_file(path)
                    if computed != sidecar[0]:
                        rejected.append(
                            (
                                path.name,
                                f"official md5 mismatch: sidecar {sidecar[0]}, "
                                f"computed {computed}",
                            )
                        )
                        continue
                    md5_ok = True
        files.append(
            SourceFile(
                path=str(path),
                filename=path.name,
                kind=kind,
                release=release,
                sequence=sequence,
                sha256=digest,
                size_bytes=path.stat().st_size,
                naming=naming,
                md5_ok=md5_ok,
                md5_expected=md5_expected,
            )
        )
    files.sort(key=lambda source: source.order_key)
    return SourceManifest(
        files=tuple(files),
        rejected=tuple(rejected),
        duplicates=tuple(duplicates),
        sequence_gaps=tuple(_sequence_gaps(files, update_starts)),
        update_starts=dict(update_starts),
    )

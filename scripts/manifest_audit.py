#!/usr/bin/env python3
"""Read-only E0 freeze-manifest identity audit (report chapter 10 tool).

Compares the freeze manifest's identity fields against the freeze-gate
requirements and prints every gap without writing anything:

- corpus identity completeness: file sizes, published/local checksums,
  ingestion commit (currently null fields make ``frozen_pending_independent_signoff``
  unverifiable);
- frozen file integrity: every ``files[*].sha256`` is recomputed against the
  file actually on disk;
- independent sign-off records: ``signoff.independent_signoffs`` and
  ``signoff.management_attestation`` must be present and populated for any
  frozen status;
- evaluation basics: eligible query count matches the target and judgment
  coverage is recorded.

Exit codes: 0 = no gaps, 1 = gaps found (fail closed), 2 = structural error
(missing or unparseable manifest).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

FROZEN_STATUSES = {"frozen_pending_independent_signoff", "frozen"}

REQUIRED_CORPUS_TEXT_FIELDS = (
    "release_name",
    "release_date",
    "source_url",
    "retrieved_at_utc",
)
REQUIRED_CORPUS_IDENTITY_FIELDS = (
    "size_bytes",
    "ingestion_commit",
)
REQUIRED_CHECKSUM_VALUES = ("published_checksum", "local_checksum")

REQUIRED_SIGNOFF_FIELDS = ("name", "role", "protocol_sha256", "verdict")
REQUIRED_ATTESTATION_FIELDS = ("attested_by", "verdict")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _is_filled(value: Any) -> bool:
    return value is not None and not (isinstance(value, str) and not value.strip())


def audit(manifest_path: Path, root: Path) -> tuple[bool, list[str], int]:
    """Return ``(ok, gaps, checks_performed)``; never writes or mutates."""
    gaps: list[str] = []
    checked = 0

    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return False, [f"manifest not found: {manifest_path}"], checked
    except json.JSONDecodeError as exc:
        return False, [f"manifest is not valid JSON: {exc}"], checked
    if not isinstance(manifest, dict):
        return False, ["manifest root is not a JSON object"], checked

    # 1. Structure -----------------------------------------------------------
    checked += 1
    for key in ("protocol_version", "evaluation_set_version", "status"):
        checked += 1
        if not _is_filled(manifest.get(key)):
            gaps.append(f"manifest.{key} is missing or empty")

    status = str(manifest.get("status", ""))
    frozen = status in FROZEN_STATUSES

    # 2. Corpus identity ------------------------------------------------------
    corpus = manifest.get("corpus")
    checked += 1
    if not isinstance(corpus, dict):
        gaps.append("manifest.corpus is missing entirely (identity unverifiable)")
        corpus = {}
    for field in REQUIRED_CORPUS_TEXT_FIELDS:
        checked += 1
        if not _is_filled(corpus.get(field)):
            gaps.append(f"corpus.{field} is missing or empty")
    for field in REQUIRED_CORPUS_IDENTITY_FIELDS:
        checked += 1
        if corpus.get(field) is None:
            gaps.append(
                f"corpus.{field} is null — corpus identity cannot be verified"
            )
    for field in REQUIRED_CHECKSUM_VALUES:
        checked += 1
        block = corpus.get(field)
        if not isinstance(block, dict):
            gaps.append(f"corpus.{field} block is missing")
        elif block.get("value") is None:
            gaps.append(f"corpus.{field}.value is null — no verifiable checksum")
        elif not _is_filled(block.get("algorithm")):
            gaps.append(f"corpus.{field}.algorithm is missing")

    # 3. Frozen file integrity ------------------------------------------------
    files = manifest.get("files")
    checked += 1
    if not isinstance(files, dict) or not files:
        gaps.append("manifest.files is missing or empty")
        files = {}
    for name, entry in sorted(files.items()):
        checked += 1
        if not isinstance(entry, dict) or not _is_filled(entry.get("path")):
            gaps.append(f"files.{name}.path is missing")
            continue
        file_path = root / str(entry["path"])
        if not file_path.is_file():
            gaps.append(f"files.{name}: referenced file does not exist: {entry['path']}")
            continue
        recorded = entry.get("sha256")
        checked += 1
        if not _is_filled(recorded):
            gaps.append(f"files.{name}.sha256 is missing")
            continue
        actual = _sha256(file_path)
        if actual != str(recorded).lower():
            gaps.append(
                f"files.{name}: sha256 mismatch — manifest {recorded} "
                f"!= actual {actual} ({entry['path']})"
            )

    # 4. Independent sign-off records ----------------------------------------
    signoff = manifest.get("signoff")
    checked += 1
    if frozen:
        if not isinstance(signoff, dict):
            gaps.append(
                "manifest.signoff is missing while status is "
                f"'{status}' — independent sign-off cannot be verified"
            )
            signoff = {}
        signoffs = signoff.get("independent_signoffs")
        checked += 1
        if not isinstance(signoffs, list) or not signoffs:
            gaps.append(
                "signoff.independent_signoffs is empty — no independent "
                "assessor has signed the freeze"
            )
        else:
            for index, record in enumerate(signoffs):
                checked += 1
                if not isinstance(record, dict):
                    gaps.append(f"signoff.independent_signoffs[{index}] is not an object")
                    continue
                for field in REQUIRED_SIGNOFF_FIELDS:
                    checked += 1
                    if not _is_filled(record.get(field)):
                        gaps.append(
                            f"signoff.independent_signoffs[{index}].{field} "
                            "is missing or empty"
                        )
        attestation = signoff.get("management_attestation")
        checked += 1
        if not isinstance(attestation, dict):
            gaps.append(
                "signoff.management_attestation is missing — no management "
                "certification recorded"
            )
            attestation = {}
        for field in REQUIRED_ATTESTATION_FIELDS:
            checked += 1
            if not _is_filled(attestation.get(field)):
                gaps.append(f"signoff.management_attestation.{field} is missing or empty")

    # 5. Evaluation basics ----------------------------------------------------
    evaluation = manifest.get("evaluation")
    checked += 1
    if not isinstance(evaluation, dict):
        gaps.append("manifest.evaluation is missing entirely")
        evaluation = {}
    eligible = evaluation.get("eligible_query_count")
    target = evaluation.get("target_query_count")
    checked += 1
    if eligible is None or target is None:
        gaps.append("evaluation.eligible_query_count / target_query_count are missing")
    elif eligible != target:
        gaps.append(
            f"evaluation.eligible_query_count ({eligible}) != "
            f"target_query_count ({target})"
        )
    checked += 1
    coverage = evaluation.get("judgment_coverage")
    if not isinstance(coverage, dict) or not coverage:
        gaps.append("evaluation.judgment_coverage is missing or empty")

    return (not gaps), gaps, checked


def _print_human(ok: bool, gaps: list[str], checked: int, manifest_path: Path) -> None:
    print(f"manifest: {manifest_path}")
    print(f"checks performed: {checked}")
    if ok:
        print("result: PASS — no identity gaps detected")
        return
    print(f"result: FAIL — {len(gaps)} gap(s) detected (fail closed)")
    for gap in gaps:
        print(f"  [MISS] {gap}")


def main(argv: list[str] | None = None) -> int:
    script_dir = Path(__file__).resolve().parent
    default_root = script_dir.parent
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--manifest",
        type=Path,
        default=default_root / "docs" / "e0" / "freeze-manifest.json",
        help="path to freeze-manifest.json (default: docs/e0/freeze-manifest.json)",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=default_root,
        help="repository root used to resolve manifest file paths",
    )
    parser.add_argument("--json", action="store_true", help="emit a JSON report")
    args = parser.parse_args(argv)

    try:
        ok, gaps, checked = audit(args.manifest.resolve(), args.root.resolve())
    except OSError as exc:
        print(f"structural error while reading inputs: {exc}", file=sys.stderr)
        return 2

    if args.json:
        print(
            json.dumps(
                {"ok": ok, "gaps": gaps, "checks": checked},
                ensure_ascii=False,
                indent=2,
            )
        )
    else:
        _print_human(ok, gaps, checked, args.manifest)
    return 0 if ok else (2 if checked == 0 else 1)


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Read-only E0 freeze-manifest identity audit (report chapter 10 tool).

Compares the freeze manifest's identity fields against the freeze-gate
requirements and prints every gap without writing anything. The tool fails
closed: exit 0 requires every mechanically verifiable check to pass.

What is verified mechanically here:

- structure: protocol/evaluation-set version and status present;
- corpus identity: ``size_bytes`` a positive integer, ``ingestion_commit`` a
  git SHA (7-64 lowercase hex) that actually exists in the repository
  history — and when git cannot answer (no repository, no binary) the
  commit is reported as unverifiable instead of silently accepted;
  ``release_date`` an ISO 8601 date, ``retrieved_at_utc`` an ISO 8601
  timestamp, ``source_url`` an http(s) URL; checksum values lowercase hex
  digests (32 or 64 chars) that are not the empty-file digest —
  placeholder strings such as ``"d41d..."`` are rejected;
- frozen file integrity: every ``files[*].sha256`` is recomputed against the
  file actually on disk, every ``files[*].size_bytes`` is compared with the
  real on-disk size, and every referenced path is confined to the
  repository (absolute paths, ``..`` traversal, and symlink components that
  resolve outside the tree are rejected);
- independent sign-off records: at least two, each with a hex protocol SHA,
  a whitelisted verdict of ``approve``, ``independence_declared: true``, and
  a referenced ``record_file`` that exists on disk with a matching
  ``record_sha256`` and the accepted template sections;
- management attestation: recorded verdict must be ``attested`` to unblock
  the freeze, with the same record-file integrity checks;
- gate evidence index: ``gate.items`` must list all 14 gate items
  (``docs/e0/signoff/README.md`` section 3), each with non-empty
  ``evidence`` and ``verified_by``.

What is NOT mechanically verifiable here (and therefore never claimed as
verified): assessor qualifications and calibration, closed-test isolation,
byte-for-byte corpus rebuild proof, and the truthfulness of any recorded
evidence. Exit 0 means "every mechanical check passed and every gate item
has recorded evidence"; it is not, by itself, proof that the E0 gate was
passed. The human records referenced by the sign-off files and gate items
remain the authority.

Exit codes: 0 = no gaps, 1 = gaps found (fail closed), 2 = structural error
(missing or unparseable manifest).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

FROZEN_STATUSES = {"frozen_pending_independent_signoff", "frozen"}

HEX32 = re.compile(r"^[0-9a-f]{32}$")
HEX64 = re.compile(r"^[0-9a-f]{64}$")
HEX_DIGEST = re.compile(r"^[0-9a-f]{32}$|^[0-9a-f]{64}$")
GIT_SHA = re.compile(r"^[0-9a-f]{7,64}$")

# Digests of empty input (md5"" / sha256"") — never plausible for a corpus.
EMPTY_DIGESTS = {
    "d41d8cd98f00b204e9800998ecf8427e",
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
}

REQUIRED_CORPUS_TEXT_FIELDS = (
    "release_name",
    "release_date",
    "source_url",
    "retrieved_at_utc",
)
REQUIRED_CHECKSUM_VALUES = ("published_checksum", "local_checksum")

MIN_INDEPENDENT_SIGNOFFS = 2
ALLOWED_SIGNOFF_VERDICTS = {"approve", "reject", "hold"}
BLOCKING_SIGNOFF_VERDICTS = {"approve"}
ALLOWED_ATTESTATION_VERDICTS = {"attested", "rejected"}

SIGNOFF_RECORD_SECTION = "Independence declaration"
ATTESTATION_RECORD_SECTION = "Attestation statement"

# The 14 gate items of docs/e0/signoff/README.md section 3.
GATE_ITEM_IDS = tuple(range(1, 15))


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _is_iso_date(value: str) -> bool:
    try:
        date.fromisoformat(value.strip())
        return True
    except ValueError:
        return False


def _is_iso_datetime(value: str) -> bool:
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        datetime.fromisoformat(text)
        return True
    except ValueError:
        return False


def _confine_repo_path(
    root: Path, rel: str, label: str, gaps: list[str]
) -> Path | None:
    """Resolve a manifest-referenced path, confining it to ``root``.

    Callers must have pre-rejected empty values, absolute paths and ``..``
    components. This function rejects any resolution that escapes ``root``
    (including via a symlinked ancestor) and any symlink component along the
    relative path, so a manifest entry can never make the auditor hash a
    file outside the repository. Returns the resolved path or None after
    recording gaps.
    """
    root_resolved = root.resolve()
    candidate = root_resolved / rel
    try:
        resolved = candidate.resolve()
        resolved.relative_to(root_resolved)
    except (OSError, ValueError):
        gaps.append(f"{label}: path resolves outside the repository root (got: {rel!r})")
        return None
    probe = root_resolved
    for part in Path(rel).parts:
        probe = probe / part
        if probe.is_symlink():
            gaps.append(f"{label}: path contains a symlink component (got: {rel!r})")
            return None
    return resolved


def _is_filled(value: Any) -> bool:
    return value is not None and not (isinstance(value, str) and not value.strip())


def _audit_record_file(
    root: Path,
    label: str,
    entry: dict[str, Any],
    required_section: str,
    gaps: list[str],
    checked: list[int],
) -> None:
    """Verify a referenced sign-off/attestation record file end to end."""
    checked[0] += 1
    record_file = entry.get("record_file")
    record_sha = entry.get("record_sha256")
    if not _is_filled(record_file):
        gaps.append(f"{label}.record_file is missing — the signed record is not linked")
        return
    if (
        not isinstance(record_file, str)
        or record_file.startswith("/")
        or "\\" in record_file
        or ".." in Path(record_file).parts
    ):
        gaps.append(f"{label}.record_file must be a repository-relative path")
        return
    path = _confine_repo_path(root, record_file, label, gaps)
    if path is None:
        return
    if not path.is_file():
        gaps.append(f"{label}.record_file does not exist: {record_file}")
        return
    checked[0] += 1
    if not isinstance(record_sha, str) or not HEX64.match(record_sha):
        gaps.append(
            f"{label}.record_sha256 must be a 64-character lowercase hex digest "
            f"(got: {record_sha!r})"
        )
        return
    actual = _sha256(path)
    checked[0] += 1
    if actual != record_sha.lower():
        gaps.append(
            f"{label}: record file hash mismatch — manifest {record_sha} != "
            f"actual {actual} ({record_file})"
        )
        return
    checked[0] += 1
    content = path.read_text(encoding="utf-8", errors="replace")
    if required_section not in content:
        gaps.append(
            f"{label}: record file does not follow the accepted template "
            f"(missing '{required_section}' section): {record_file}"
        )


def _commit_exists_in_history(root: Path, commit: str) -> bool | None:
    """True/False when the repository can answer, None when unverifiable."""
    if not (root / ".git").exists():
        return None
    try:
        result = subprocess.run(
            ["git", "-C", str(root), "cat-file", "-e", f"{commit}^{{commit}}"],
            check=False,
            capture_output=True,
        )
    except FileNotFoundError:
        return None
    return result.returncode == 0


def _audit_corpus(corpus: dict[str, Any], root: Path, gaps: list[str], checked: list[int]) -> None:
    checked[0] += 1
    for field in REQUIRED_CORPUS_TEXT_FIELDS:
        checked[0] += 1
        if not _is_filled(corpus.get(field)):
            gaps.append(f"corpus.{field} is missing or empty")
    release_date = corpus.get("release_date")
    checked[0] += 1
    if _is_filled(release_date) and (
        not isinstance(release_date, str) or not _is_iso_date(release_date)
    ):
        gaps.append(
            f"corpus.release_date must be an ISO 8601 date (YYYY-MM-DD, "
            f"got: {release_date!r})"
        )
    retrieved_at = corpus.get("retrieved_at_utc")
    checked[0] += 1
    if _is_filled(retrieved_at) and (
        not isinstance(retrieved_at, str) or not _is_iso_datetime(retrieved_at)
    ):
        gaps.append(
            f"corpus.retrieved_at_utc must be an ISO 8601 UTC timestamp "
            f"(got: {retrieved_at!r})"
        )
    source_url = corpus.get("source_url")
    checked[0] += 1
    if _is_filled(source_url):
        parsed = urlparse(source_url) if isinstance(source_url, str) else None
        if parsed is None or parsed.scheme not in ("http", "https") or not parsed.netloc:
            gaps.append(
                f"corpus.source_url must be an http(s) URL (got: {source_url!r})"
            )
    size_bytes = corpus.get("size_bytes")
    checked[0] += 1
    if size_bytes is None:
        gaps.append("corpus.size_bytes is null — corpus identity cannot be verified")
    elif isinstance(size_bytes, bool) or not isinstance(size_bytes, int):
        gaps.append(
            f"corpus.size_bytes must be a positive integer (got: {size_bytes!r})"
        )
    elif size_bytes <= 0:
        gaps.append(f"corpus.size_bytes must be a positive integer (got: {size_bytes})")
    for field in REQUIRED_CHECKSUM_VALUES:
        checked[0] += 1
        block = corpus.get(field)
        if not isinstance(block, dict):
            gaps.append(f"corpus.{field} block is missing")
            continue
        if not _is_filled(block.get("algorithm")):
            gaps.append(f"corpus.{field}.algorithm is missing")
        value = block.get("value")
        checked[0] += 1
        if value is None:
            gaps.append(f"corpus.{field}.value is null — no verifiable checksum")
        elif not isinstance(value, str) or not HEX_DIGEST.match(value):
            gaps.append(
                f"corpus.{field}.value must be a 32- or 64-character lowercase "
                f"hex digest, not a placeholder (got: {value!r})"
            )
        elif value in EMPTY_DIGESTS:
            gaps.append(
                f"corpus.{field}.value is the empty-input digest — implausible "
                "for a real corpus"
            )
    commit = corpus.get("ingestion_commit")
    checked[0] += 1
    if commit is None:
        gaps.append("corpus.ingestion_commit is null — corpus identity cannot be verified")
    elif not isinstance(commit, str) or not GIT_SHA.match(commit):
        gaps.append(
            f"corpus.ingestion_commit must be a git SHA (7-64 lowercase hex, "
            f"got: {commit!r})"
        )
    else:
        checked[0] += 1
        exists = _commit_exists_in_history(root, commit)
        if exists is False:
            gaps.append(
                f"corpus.ingestion_commit {commit} is not found in this "
                "repository's history — it cannot be linked to the recorded run"
            )
        elif exists is None:
            gaps.append(
                f"corpus.ingestion_commit {commit} cannot be verified — no git "
                "repository or git binary is available at the audit root "
                "(uncertainty is reported, never accepted)"
            )


def _audit_signoff(
    manifest: dict[str, Any],
    root: Path,
    status: str,
    gaps: list[str],
    checked: list[int],
) -> None:
    checked[0] += 1
    signoff = manifest.get("signoff")
    if not isinstance(signoff, dict):
        gaps.append(
            "manifest.signoff is missing while status is "
            f"'{status}' — independent sign-off cannot be verified"
        )
        return
    signoffs = signoff.get("independent_signoffs")
    checked[0] += 1
    if not isinstance(signoffs, list) or not signoffs:
        gaps.append(
            "signoff.independent_signoffs is empty — no independent "
            "assessor has signed the freeze"
        )
        signoffs = []
    checked[0] += 1
    if len(signoffs) < MIN_INDEPENDENT_SIGNOFFS:
        gaps.append(
            f"signoff.independent_signoffs requires at least "
            f"{MIN_INDEPENDENT_SIGNOFFS} independent assessors (got: {len(signoffs)})"
        )
    seen_names: set[str] = set()
    for index, record in enumerate(signoffs):
        checked[0] += 1
        if not isinstance(record, dict):
            gaps.append(f"signoff.independent_signoffs[{index}] is not an object")
            continue
        for field in ("name", "role"):
            checked[0] += 1
            if not _is_filled(record.get(field)):
                gaps.append(f"signoff.independent_signoffs[{index}].{field} is missing or empty")
        checked[0] += 1
        name = str(record.get("name", ""))
        if name:
            if name in seen_names:
                gaps.append(
                    f"signoff.independent_signoffs[{index}]: duplicate signer '{name}'"
                )
            seen_names.add(name)
        checked[0] += 1
        protocol_sha = record.get("protocol_sha256")
        if not isinstance(protocol_sha, str) or not HEX64.match(protocol_sha):
            gaps.append(
                f"signoff.independent_signoffs[{index}].protocol_sha256 must be "
                f"a 64-character lowercase hex digest (got: {protocol_sha!r})"
            )
        checked[0] += 1
        verdict = record.get("verdict")
        if verdict not in ALLOWED_SIGNOFF_VERDICTS:
            gaps.append(
                f"signoff.independent_signoffs[{index}].verdict must be one of "
                f"{sorted(ALLOWED_SIGNOFF_VERDICTS)} (got: {verdict!r})"
            )
        elif verdict not in BLOCKING_SIGNOFF_VERDICTS:
            gaps.append(
                f"signoff.independent_signoffs[{index}]: verdict '{verdict}' "
                "does not unblock the freeze"
            )
        checked[0] += 1
        declared = record.get("independence_declared")
        if declared is not True:
            gaps.append(
                f"signoff.independent_signoffs[{index}].independence_declared "
                f"must be true — independence is not attested (got: {declared!r})"
            )
        _audit_record_file(
            root,
            f"signoff.independent_signoffs[{index}]",
            record,
            SIGNOFF_RECORD_SECTION,
            gaps,
            checked,
        )
    attestation = signoff.get("management_attestation")
    checked[0] += 1
    if not isinstance(attestation, dict):
        gaps.append(
            "signoff.management_attestation is missing — no management "
            "certification recorded"
        )
        return
    checked[0] += 1
    if not _is_filled(attestation.get("attested_by")):
        gaps.append("signoff.management_attestation.attested_by is missing or empty")
    checked[0] += 1
    verdict = attestation.get("verdict")
    if verdict not in ALLOWED_ATTESTATION_VERDICTS:
        gaps.append(
            f"signoff.management_attestation.verdict must be one of "
            f"{sorted(ALLOWED_ATTESTATION_VERDICTS)} (got: {verdict!r})"
        )
    elif verdict != "attested":
        gaps.append(
            f"signoff.management_attestation: verdict '{verdict}' does not "
            "unblock the freeze"
        )
    _audit_record_file(
        root,
        "signoff.management_attestation",
        attestation,
        ATTESTATION_RECORD_SECTION,
        gaps,
        checked,
    )


def _audit_gate(manifest: dict[str, Any], status: str, gaps: list[str], checked: list[int]) -> None:
    checked[0] += 1
    gate = manifest.get("gate")
    if not isinstance(gate, dict):
        gaps.append(
            "manifest.gate is missing while status is "
            f"'{status}' — the 14 gate items have no recorded evidence index"
        )
        return
    items = gate.get("items")
    checked[0] += 1
    if not isinstance(items, list):
        gaps.append("gate.items must be a list of the 14 gate records")
        return
    seen_ids: set[int] = set()
    for index, item in enumerate(items):
        checked[0] += 1
        if not isinstance(item, dict):
            gaps.append(f"gate.items[{index}] is not an object")
            continue
        item_id = item.get("id")
        checked[0] += 1
        if isinstance(item_id, bool) or not isinstance(item_id, int) or item_id not in GATE_ITEM_IDS:
            gaps.append(
                f"gate.items[{index}].id must be one of {list(GATE_ITEM_IDS)} "
                f"(got: {item_id!r})"
            )
            continue
        if item_id in seen_ids:
            gaps.append(f"gate.items[{index}]: duplicate gate item id {item_id}")
        seen_ids.add(item_id)
        for field in ("evidence", "verified_by"):
            checked[0] += 1
            if not _is_filled(item.get(field)):
                gaps.append(
                    f"gate.items[{index}] (id {item_id}): {field} is missing "
                    "or empty — no recorded evidence"
                )
    checked[0] += 1
    missing_ids = [gid for gid in GATE_ITEM_IDS if gid not in seen_ids]
    if missing_ids:
        gaps.append(
            f"gate.items is missing gate item ids: {missing_ids} — the gate "
            "index is incomplete"
        )


NUMERIC_COVERAGE_FIELDS = (
    "pooled_records",
    "records_with_two_initial_judgments",
    "adjudicated_disagreements",
    "queries_with_adjudicated_relevant_record",
)


def _audit_judgment_coverage(
    coverage: dict[str, Any],
    eligible: int | None,
    gaps: list[str],
    checked: list[int],
) -> None:
    """Mechanical consistency of the judgment-coverage accounting block."""
    values: dict[str, int] = {}
    for field in NUMERIC_COVERAGE_FIELDS:
        checked[0] += 1
        value = coverage.get(field)
        if value is None:
            gaps.append(
                f"evaluation.judgment_coverage.{field} is missing — "
                "coverage accounting is unverifiable"
            )
        elif isinstance(value, bool) or not isinstance(value, int) or value < 0:
            gaps.append(
                f"evaluation.judgment_coverage.{field} must be a non-negative "
                f"integer (got: {value!r})"
            )
        else:
            values[field] = value
    checked[0] += 1
    if not _is_filled(coverage.get("pool_definition_at_freeze")):
        gaps.append(
            "evaluation.judgment_coverage.pool_definition_at_freeze is missing "
            "or empty — the candidate-pool provenance is unrecorded"
        )
    labels = coverage.get("final_labels")
    checked[0] += 1
    label_values: dict[str, int] = {}
    if not isinstance(labels, dict) or set(labels) != {"R", "N", "U"}:
        gaps.append(
            "evaluation.judgment_coverage.final_labels must record exactly the "
            "R/N/U label counts"
        )
    else:
        for key in sorted(labels):
            value = labels[key]
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                gaps.append(
                    f"evaluation.judgment_coverage.final_labels.{key} must be a "
                    f"non-negative integer (got: {value!r})"
                )
            else:
                label_values[key] = value
        if len(label_values) == 3 and "pooled_records" in values:
            total = sum(label_values.values())
            checked[0] += 1
            if total != values["pooled_records"]:
                gaps.append(
                    f"evaluation.judgment_coverage: final_labels sum ({total}) "
                    f"!= pooled_records ({values['pooled_records']}) — the "
                    "judgment accounting does not close"
                )
    checked[0] += 1
    if (
        "adjudicated_disagreements" in values
        and "records_with_two_initial_judgments" in values
        and values["adjudicated_disagreements"]
        > values["records_with_two_initial_judgments"]
    ):
        gaps.append(
            "evaluation.judgment_coverage: adjudicated_disagreements exceeds "
            "records_with_two_initial_judgments"
        )
    checked[0] += 1
    if (
        eligible is not None
        and "queries_with_adjudicated_relevant_record" in values
        and values["queries_with_adjudicated_relevant_record"] > eligible
    ):
        gaps.append(
            "evaluation.judgment_coverage: queries_with_adjudicated_relevant_record "
            "exceeds eligible_query_count"
        )


def audit(manifest_path: Path, root: Path) -> tuple[bool, list[str], int]:
    """Return ``(ok, gaps, checks_performed)``; never writes or mutates."""
    gaps: list[str] = []
    checked = [0]

    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return False, [f"manifest not found: {manifest_path}"], 0
    except json.JSONDecodeError as exc:
        return False, [f"manifest is not valid JSON: {exc}"], 0
    if not isinstance(manifest, dict):
        return False, ["manifest root is not a JSON object"], 0

    for key in ("protocol_version", "evaluation_set_version", "status"):
        checked[0] += 1
        if not _is_filled(manifest.get(key)):
            gaps.append(f"manifest.{key} is missing or empty")

    status = str(manifest.get("status", ""))
    frozen = status in FROZEN_STATUSES

    corpus = manifest.get("corpus")
    checked[0] += 1
    if not isinstance(corpus, dict):
        gaps.append("manifest.corpus is missing entirely (identity unverifiable)")
        corpus = {}
    _audit_corpus(corpus, root, gaps, checked)

    files = manifest.get("files")
    checked[0] += 1
    if not isinstance(files, dict) or not files:
        gaps.append("manifest.files is missing or empty")
        files = {}
    for name, entry in sorted(files.items()):
        checked[0] += 1
        if not isinstance(entry, dict) or not _is_filled(entry.get("path")):
            gaps.append(f"files.{name}.path is missing")
            continue
        rel = str(entry["path"])
        if rel.startswith("/") or "\\" in rel or ".." in Path(rel).parts:
            gaps.append(
                f"files.{name}.path must be a repository-relative path (got: {rel!r})"
            )
            continue
        file_path = _confine_repo_path(root, rel, f"files.{name}", gaps)
        if file_path is None:
            continue
        if not file_path.is_file():
            gaps.append(
                f"files.{name}: referenced file does not exist: {rel}"
            )
            continue
        recorded = entry.get("sha256")
        checked[0] += 1
        if not _is_filled(recorded):
            gaps.append(f"files.{name}.sha256 is missing")
            continue
        actual = _sha256(file_path)
        checked[0] += 1
        if actual != str(recorded).lower():
            gaps.append(
                f"files.{name}: sha256 mismatch — manifest {recorded} "
                f"!= actual {actual} ({rel})"
            )
        size = entry.get("size_bytes")
        checked[0] += 1
        if size is None:
            gaps.append(
                f"files.{name}.size_bytes is missing — file size cannot be verified"
            )
        elif isinstance(size, bool) or not isinstance(size, int) or size < 0:
            gaps.append(
                f"files.{name}.size_bytes must be a non-negative integer (got: {size!r})"
            )
        else:
            actual_size = file_path.stat().st_size
            checked[0] += 1
            if actual_size != size:
                gaps.append(
                    f"files.{name}: size_bytes mismatch — manifest {size} "
                    f"!= actual {actual_size} ({rel})"
                )

    if frozen:
        _audit_signoff(manifest, root, status, gaps, checked)
        _audit_gate(manifest, status, gaps, checked)

    evaluation = manifest.get("evaluation")
    checked[0] += 1
    if not isinstance(evaluation, dict):
        gaps.append("manifest.evaluation is missing entirely")
        evaluation = {}
    eligible = evaluation.get("eligible_query_count")
    target = evaluation.get("target_query_count")
    counts_valid = True
    for field, value in (
        ("eligible_query_count", eligible),
        ("target_query_count", target),
    ):
        checked[0] += 1
        if value is None:
            gaps.append(f"evaluation.{field} is missing — query accounting is unverifiable")
            counts_valid = False
        elif isinstance(value, bool) or not isinstance(value, int) or value < 0:
            gaps.append(
                f"evaluation.{field} must be a non-negative integer (got: {value!r})"
            )
            counts_valid = False
    checked[0] += 1
    if counts_valid and eligible != target:
        gaps.append(
            f"evaluation.eligible_query_count ({eligible}) != "
            f"target_query_count ({target})"
        )
    checked[0] += 1
    coverage = evaluation.get("judgment_coverage")
    if not isinstance(coverage, dict) or not coverage:
        gaps.append("evaluation.judgment_coverage is missing or empty")
    else:
        _audit_judgment_coverage(
            coverage, eligible if counts_valid else None, gaps, checked
        )

    return (not gaps), gaps, checked[0]


GATE_SCOPE_NOTE = (
    "mechanically verified here: corpus identity formats, ingestion commit "
    "existence in history (git-unreachable commits fail closed), file hashes "
    "and sizes, repository-path confinement, sign-off/attestation record "
    "integrity, gate evidence completeness, judgment-coverage arithmetic. "
    "NOT mechanically verifiable here: assessor qualifications, calibration "
    "batch, closed-test isolation, byte-for-byte rebuild proof, and the "
    "truthfulness of recorded evidence — the human records referenced by "
    "gate items remain the authority. Exit 0 is not, by itself, proof that "
    "the E0 gate was passed."
)


def _print_human(ok: bool, gaps: list[str], checked: int, manifest_path: Path) -> None:
    print(f"manifest: {manifest_path}")
    print(f"checks performed: {checked}")
    if ok:
        print("result: PASS — all mechanically verifiable checks passed")
    else:
        print(f"result: FAIL — {len(gaps)} gap(s) detected (fail closed)")
        for gap in gaps:
            print(f"  [MISS] {gap}")
    print(f"scope: {GATE_SCOPE_NOTE}")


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
                {"ok": ok, "gaps": gaps, "checks": checked, "scope": GATE_SCOPE_NOTE},
                ensure_ascii=False,
                indent=2,
            )
        )
    else:
        _print_human(ok, gaps, checked, args.manifest)
    return 0 if ok else (2 if checked == 0 else 1)


if __name__ == "__main__":
    sys.exit(main())

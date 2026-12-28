"""Tests for scripts/manifest_audit.py — the read-only freeze identity audit.

Includes the negative cases demanded by the 2026-12-28 PR review: placeholder
checksums, non-integer sizes, malformed commits, missing/unverifiable sign-off
records and incomplete gate evidence must all be rejected (fail closed).
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT = REPO_ROOT / "scripts" / "manifest_audit.py"

SIGNOFF_BODY = """# Independent Sign-off — E0 Evaluation Set Freeze

## Signer identity

- **Name:** {name}
- **Role / affiliation:** independent assessor
- **Date (UTC):** 2026-12-28T00:00:00Z

## Independence declaration

- [x] I did not author any query in the frozen evaluation set.

## Verdict

- **Verdict:** approve
- **Signature:** {name}
"""

ATTESTATION_BODY = """# Management Attestation — E0 Evaluation Readiness

## Attesting party

- **Name:** Project owner

## Attestation statement

I attest that the decisions above were taken knowingly by the project owner.

- **Attestation verdict** (attested / rejected with reasons): attested
- **Signature:** Project owner
"""


def _run(*argv: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *argv],
        check=False,
        capture_output=True,
        text=True,
    )


def _write(root: Path, relative: str, body: str) -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


def _load_auditor():
    """Load the auditor module in-process (single filesystem view)."""
    spec = importlib.util.spec_from_file_location("manifest_audit_mod", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _gate_items(**overrides: str) -> list[dict[str, str]]:
    items = []
    for gid in range(1, 15):
        item = {"id": gid, "evidence": f"evidence-{gid}", "verified_by": "owner"}
        item.update(overrides)
        items.append(item)
    return items


def _git_init_commit(root: Path) -> str:
    """Create a real git history in ``root`` and return its HEAD SHA."""

    def _git(*argv: str) -> str:
        return subprocess.run(
            ["git", *argv], check=True, capture_output=True, text=True
        ).stdout.strip()

    _git("init", "-q", str(root))
    _git("-C", str(root), "add", "docs/e0/queries.csv", "docs/e0/judgments.csv")
    _git(
        "-C",
        str(root),
        "-c",
        "user.email=test@example.com",
        "-c",
        "user.name=test",
        "commit",
        "-q",
        "-m",
        "fixture corpus import",
    )
    return _git("-C", str(root), "rev-parse", "HEAD")


def _complete_manifest(root: Path) -> dict[str, Any]:
    """Write a fully valid manifest with its record files; return the dict."""
    queries = "query_id,text\nq1,diabetes\n"
    judgments = "query_id,pmid,label\nq1,42,R\n"
    _write(root, "docs/e0/queries.csv", queries)
    _write(root, "docs/e0/judgments.csv", judgments)
    signoff_a = SIGNOFF_BODY.format(name="Assessor A")
    signoff_b = SIGNOFF_BODY.format(name="Assessor B")
    attestation = ATTESTATION_BODY
    record_a = _write(root, "docs/e0/signoff/signoff-a.md", signoff_a)
    record_b = _write(root, "docs/e0/signoff/signoff-b.md", signoff_b)
    attestation_record = _write(
        root, "docs/e0/signoff/management-attestation.md", attestation
    )
    # A fully verifiable manifest links its ingestion commit to a real git
    # history, so the fixture creates one and uses its actual HEAD SHA.
    ingestion_commit = _git_init_commit(root)
    queries_bytes = (root / "docs/e0/queries.csv").stat().st_size
    judgments_bytes = (root / "docs/e0/judgments.csv").stat().st_size
    manifest: dict[str, Any] = {
        "protocol_version": "0.1",
        "evaluation_set_version": "e0-v1",
        "status": "frozen_pending_independent_signoff",
        "corpus": {
            "release_name": "pubmed26",
            "release_date": "2026-01-29",
            "source_url": "https://ftp.ncbi.nlm.nih.gov/pubmed/baseline/",
            "retrieved_at_utc": "2026-12-26T07:38:38Z",
            "size_bytes": 123456789,
            "published_checksum": {
                "algorithm": "md5-per-file",
                "value": "5" * 64,
            },
            "local_checksum": {"algorithm": "sha256", "value": "a" * 64},
            "ingestion_commit": ingestion_commit,
        },
        "files": {
            "queries": {
                "path": "docs/e0/queries.csv",
                "sha256": _sha(queries),
                "size_bytes": queries_bytes,
            },
            "judgments": {
                "path": "docs/e0/judgments.csv",
                "sha256": _sha(judgments),
                "size_bytes": judgments_bytes,
            },
        },
        "evaluation": {
            "eligible_query_count": 50,
            "target_query_count": 50,
            "judgment_coverage": {
                "pool_definition_at_freeze": "anchor-only pool",
                "pooled_records": 96,
                "records_with_two_initial_judgments": 96,
                "adjudicated_disagreements": 12,
                "final_labels": {"R": 85, "N": 5, "U": 6},
                "queries_with_adjudicated_relevant_record": 50,
            },
        },
        "signoff": {
            "independent_signoffs": [
                {
                    "name": "Assessor A",
                    "role": "independent assessor",
                    "protocol_sha256": "1" * 64,
                    "verdict": "approve",
                    "independence_declared": True,
                    "record_file": str(record_a.relative_to(root)),
                    "record_sha256": _sha(signoff_a),
                },
                {
                    "name": "Assessor B",
                    "role": "independent assessor",
                    "protocol_sha256": "2" * 64,
                    "verdict": "approve",
                    "independence_declared": True,
                    "record_file": str(record_b.relative_to(root)),
                    "record_sha256": _sha(signoff_b),
                },
            ],
            "management_attestation": {
                "attested_by": "Project owner",
                "verdict": "attested",
                "record_file": str(attestation_record.relative_to(root)),
                "record_sha256": _sha(attestation),
            },
        },
        "gate": {"items": _gate_items()},
    }
    _write(root, "docs/e0/freeze-manifest.json", json.dumps(manifest, indent=2))
    return manifest


class TestManifestAuditPositive(unittest.TestCase):
    def test_real_repo_manifest_fails_closed_on_known_gaps(self) -> None:
        result = _run("--json")
        self.assertEqual(result.returncode, 1, result.stdout)
        report = json.loads(result.stdout)
        self.assertFalse(report["ok"])
        self.assertGreater(report["checks"], 0)
        joined = "\n".join(report["gaps"])
        self.assertIn("corpus.size_bytes is null", joined)
        self.assertIn("corpus.ingestion_commit is null", joined)
        self.assertIn("corpus.published_checksum.value is null", joined)
        self.assertIn("manifest.signoff is missing", joined)
        self.assertIn("manifest.gate is missing", joined)
        self.assertIn("scope", report)

    def test_complete_synthetic_manifest_passes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _complete_manifest(root)
            manifest_path = root / "docs/e0/freeze-manifest.json"
            result = _run(
                "--manifest", str(manifest_path), "--root", str(root), "--json"
            )
            self.assertEqual(result.returncode, 0, result.stdout)
            report = json.loads(result.stdout)
            self.assertTrue(report["ok"])
            self.assertEqual(report["gaps"], [])

    def test_non_frozen_status_skips_signoff_and_gate_checks(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = _complete_manifest(root)
            manifest["status"] = "not_frozen"
            manifest["signoff"] = {}
            manifest["gate"] = {}
            manifest_path = _write(
                root, "docs/e0/freeze-manifest.json", json.dumps(manifest, indent=2)
            )
            result = _run(
                "--manifest", str(manifest_path), "--root", str(root), "--json"
            )
            self.assertEqual(result.returncode, 0, result.stdout)


class TestManifestAuditNegative(unittest.TestCase):
    def _run_complete(self, mutate) -> tuple[int, list[str]]:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = _complete_manifest(root)
            mutate(manifest, root)
            manifest_path = _write(
                root, "docs/e0/freeze-manifest.json", json.dumps(manifest, indent=2)
            )
            result = _run(
                "--manifest", str(manifest_path), "--root", str(root), "--json"
            )
            self.assertEqual(result.returncode, 1, result.stdout)
            return result.returncode, json.loads(result.stdout)["gaps"]

    # ---- placeholder / malformed checksums -------------------------------
    def test_placeholder_checksum_values_are_rejected(self) -> None:
        _, gaps = self._run_complete(
            lambda m, r: m["corpus"].__setitem__(
                "published_checksum", {"algorithm": "md5-per-file", "value": "d41d..."}
            )
        )
        joined = "\n".join(gaps)
        self.assertIn("corpus.published_checksum.value must be", joined)
        self.assertIn("not a placeholder", joined)

    def test_short_fake_checksum_is_rejected(self) -> None:
        _, gaps = self._run_complete(
            lambda m, r: m["corpus"].__setitem__(
                "local_checksum", {"algorithm": "sha256", "value": "abc..."}
            )
        )
        self.assertIn("corpus.local_checksum.value must be", "\n".join(gaps))

    def test_uppercase_checksum_is_rejected(self) -> None:
        _, gaps = self._run_complete(
            lambda m, r: m["corpus"]["local_checksum"].__setitem__("value", "A" * 64)
        )
        self.assertIn("corpus.local_checksum.value must be", "\n".join(gaps))

    def test_empty_input_digest_is_rejected(self) -> None:
        _, gaps = self._run_complete(
            lambda m, r: m["corpus"]["local_checksum"].__setitem__(
                "value", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
            )
        )
        self.assertIn("empty-input digest", "\n".join(gaps))

    # ---- corpus identity --------------------------------------------------
    def test_size_bytes_must_be_positive_integer(self) -> None:
        for bad in (0, -5, "123456789", True, 1.5):
            _, gaps = self._run_complete(
                lambda m, r, value=bad: m["corpus"].__setitem__("size_bytes", value)
            )
            self.assertIn(
                "corpus.size_bytes must be a positive integer", "\n".join(gaps), repr(bad)
            )

    def test_malformed_ingestion_commit_is_rejected(self) -> None:
        for bad in ("not-a-commit", "ZZZ1234", 123, "0" * 65):
            _, gaps = self._run_complete(
                lambda m, r, value=bad: m["corpus"].__setitem__("ingestion_commit", value)
            )
            self.assertIn(
                "corpus.ingestion_commit must be a git SHA", "\n".join(gaps), repr(bad)
            )

    def test_ingestion_commit_is_linked_to_repository_history(self) -> None:
        def _git(*argv: str) -> str:
            return subprocess.run(
                ["git", *argv], check=True, capture_output=True, text=True
            ).stdout.strip()

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = _complete_manifest(root)
            _git("init", "-q", str(root))
            _git(
                "-C",
                str(root),
                "-c",
                "user.email=test@example.com",
                "-c",
                "user.name=test",
                "commit",
                "--allow-empty",
                "-q",
                "-m",
                "init",
            )
            real_sha = _git("-C", str(root), "rev-parse", "HEAD")
            manifest_path = _write(
                root, "docs/e0/freeze-manifest.json", json.dumps(manifest, indent=2)
            )
            manifest["corpus"]["ingestion_commit"] = real_sha
            _write(root, "docs/e0/freeze-manifest.json", json.dumps(manifest, indent=2))
            result = _run(
                "--manifest", str(manifest_path), "--root", str(root), "--json"
            )
            self.assertEqual(result.returncode, 0, result.stdout)
            # An unknown SHA in a real repository must be flagged.
            manifest["corpus"]["ingestion_commit"] = "f" * 40
            _write(root, "docs/e0/freeze-manifest.json", json.dumps(manifest, indent=2))
            result = _run(
                "--manifest", str(manifest_path), "--root", str(root), "--json"
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn(
                "not found in this repository's history", json.loads(result.stdout)["gaps"][0]
            )

    # ---- sign-off records -------------------------------------------------
    def test_missing_signoff_record_file_is_rejected(self) -> None:
        _, gaps = self._run_complete(
            lambda m, r: m["signoff"]["independent_signoffs"][0].__setitem__(
                "record_file", "docs/e0/signoff/does-not-exist.md"
            )
        )
        self.assertIn("record_file does not exist", "\n".join(gaps))

    def test_record_file_hash_mismatch_is_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            path = root / manifest["signoff"]["independent_signoffs"][0]["record_file"]
            path.write_text(path.read_text() + "tampered\n", encoding="utf-8")

        _, gaps = self._run_complete(mutate)
        self.assertIn("record file hash mismatch", "\n".join(gaps))

    def test_independence_not_declared_is_rejected(self) -> None:
        for bad in (False, None, "yes"):
            _, gaps = self._run_complete(
                lambda m, r, value=bad: m["signoff"]["independent_signoffs"][0]
                .__setitem__("independence_declared", value)
            )
            self.assertIn(
                "independence_declared must be true", "\n".join(gaps), repr(bad)
            )

    def test_non_approving_verdict_does_not_unblock(self) -> None:
        for bad in ("reject", "hold"):
            _, gaps = self._run_complete(
                lambda m, r, value=bad: m["signoff"]["independent_signoffs"][0]
                .__setitem__("verdict", value)
            )
            self.assertIn("does not unblock the freeze", "\n".join(gaps), bad)

    def test_unknown_verdict_is_rejected(self) -> None:
        _, gaps = self._run_complete(
            lambda m, r: m["signoff"]["independent_signoffs"][0].__setitem__(
                "verdict", "sure-ok"
            )
        )
        self.assertIn("verdict must be one of", "\n".join(gaps))

    def test_single_signoff_is_insufficient(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            manifest["signoff"]["independent_signoffs"] = [
                manifest["signoff"]["independent_signoffs"][0]
            ]

        _, gaps = self._run_complete(mutate)
        self.assertIn("requires at least 2 independent assessors", "\n".join(gaps))

    def test_duplicate_signer_is_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            manifest["signoff"]["independent_signoffs"][1]["name"] = "Assessor A"

        _, gaps = self._run_complete(mutate)
        self.assertIn("duplicate signer", "\n".join(gaps))

    def test_malformed_protocol_sha_is_rejected(self) -> None:
        _, gaps = self._run_complete(
            lambda m, r: m["signoff"]["independent_signoffs"][0].__setitem__(
                "protocol_sha256", "deadbeef"
            )
        )
        self.assertIn("protocol_sha256 must be", "\n".join(gaps))

    def test_record_file_off_template_is_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            path = root / manifest["signoff"]["independent_signoffs"][0]["record_file"]
            path.write_text("a free-form note without template sections\n", encoding="utf-8")
            manifest["signoff"]["independent_signoffs"][0]["record_sha256"] = _sha(
                path.read_text()
            )

        _, gaps = self._run_complete(mutate)
        self.assertIn("does not follow the accepted template", "\n".join(gaps))

    def test_rejected_attestation_does_not_unblock(self) -> None:
        _, gaps = self._run_complete(
            lambda m, r: m["signoff"]["management_attestation"].__setitem__(
                "verdict", "rejected"
            )
        )
        self.assertIn("does not unblock the freeze", "\n".join(gaps))

    # ---- gate evidence ----------------------------------------------------
    def test_incomplete_gate_items_are_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            manifest["gate"]["items"] = manifest["gate"]["items"][:10]

        _, gaps = self._run_complete(mutate)
        joined = "\n".join(gaps)
        self.assertIn("missing gate item ids", joined)

    def test_gate_item_without_evidence_is_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            manifest["gate"]["items"][6]["evidence"] = ""

        _, gaps = self._run_complete(mutate)
        self.assertIn("no recorded evidence", "\n".join(gaps))

    def test_gate_item_with_unknown_id_is_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            manifest["gate"]["items"][0]["id"] = 99

        _, gaps = self._run_complete(mutate)
        self.assertIn("id must be one of", "\n".join(gaps))

    # ---- tampered frozen file ---------------------------------------------
    def test_tampered_frozen_file_is_detected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _complete_manifest(root)
            _write(root, "docs/e0/queries.csv", "query_id,text\nq1,tampered\n")
            result = _run(
                "--manifest",
                str(root / "docs/e0/freeze-manifest.json"),
                "--root",
                str(root),
            )
            self.assertEqual(result.returncode, 1)
            self.assertIn("sha256 mismatch", result.stdout)

    def test_missing_manifest_exits_structural_error(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            result = _run("--manifest", str(Path(directory) / "absent.json"), "--json")
            self.assertEqual(result.returncode, 2)
            report = json.loads(result.stdout)
            self.assertFalse(report["ok"])
            self.assertIn("not found", report["gaps"][0])

    # ---- repository-path confinement (2026-12-28 audit round) -------------
    def test_absolute_path_in_files_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            outside = Path(directory) / "outside"
            outside.mkdir()
            secret = outside / "secret.txt"
            secret.write_text("outside the repository")
            _, gaps = self._run_complete(
                lambda m, r: m["files"].__setitem__(
                    "leak",
                    {"path": str(secret), "sha256": _sha(secret.read_text())},
                )
            )
            joined = "\n".join(gaps)
            self.assertIn("files.leak.path must be a repository-relative path", joined)

    def test_parent_traversal_in_files_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _complete_manifest(root)
            outside_dir = root.parent / "escape_probe"
            outside_dir.mkdir(exist_ok=True)
            secret = outside_dir / "secret.txt"
            secret.write_text("outside")
            secret_sha = _sha("outside")
            try:
                _, gaps = self._run_complete(
                    lambda m, r: m["files"].__setitem__(
                        "leak",
                        {"path": "../escape_probe/secret.txt", "sha256": secret_sha},
                    )
                )
                joined = "\n".join(gaps)
                self.assertIn("files.leak.path must be a repository-relative path", joined)
            finally:
                shutil.rmtree(outside_dir, ignore_errors=True)

    def test_symlink_escape_outside_root_is_rejected(self) -> None:
        """A symlink resolving outside the repo must never be hashed."""
        module = _load_auditor()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _complete_manifest(root)
            outside_dir = root.parent / "symlink_probe"
            outside_dir.mkdir(exist_ok=True)
            secret = outside_dir / "secret.txt"
            secret.write_text("outside")
            secret_sha = _sha("outside")
            link = root / "docs" / "e0" / "linked-queries.csv"
            try:
                try:
                    os.symlink(secret, link)
                except (OSError, NotImplementedError):
                    self.skipTest("symlinks unavailable in this environment")
                if not link.is_symlink():
                    self.skipTest(
                        "symlink creation is silently unavailable in this "
                        "environment"
                    )
                manifest_path = root / "docs/e0/freeze-manifest.json"
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                manifest["files"]["leak"] = {
                    "path": "docs/e0/linked-queries.csv",
                    "sha256": secret_sha,
                    "size_bytes": secret.stat().st_size,
                }
                manifest_path.write_text(json.dumps(manifest, indent=2))
                ok, gaps, _checked = module.audit(manifest_path, root)
                joined = "\n".join(gaps)
                self.assertFalse(ok)
                self.assertIn(
                    "files.leak: path resolves outside the repository root", joined
                )
                self.assertNotIn("no gaps", joined)
            finally:
                if link.is_symlink():
                    link.unlink()
                shutil.rmtree(outside_dir, ignore_errors=True)

    def test_in_repo_symlink_component_is_rejected(self) -> None:
        """A symlink redirect inside the repo must be reported as such."""
        module = _load_auditor()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _complete_manifest(root)
            link = root / "docs" / "e0" / "redirected-queries.csv"
            try:
                try:
                    os.symlink(root / "docs" / "e0" / "queries.csv", link)
                except (OSError, NotImplementedError):
                    self.skipTest("symlinks unavailable in this environment")
                if not link.is_symlink():
                    self.skipTest(
                        "symlink creation is silently unavailable in this "
                        "environment"
                    )
                manifest_path = root / "docs/e0/freeze-manifest.json"
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                manifest["files"]["redirect"] = {
                    "path": "docs/e0/redirected-queries.csv",
                    "sha256": _sha("query_id,text\nq1,diabetes\n"),
                    "size_bytes": link.stat().st_size,
                }
                manifest_path.write_text(json.dumps(manifest, indent=2))
                ok, gaps, _checked = module.audit(manifest_path, root)
                joined = "\n".join(gaps)
                self.assertFalse(ok)
                self.assertIn(
                    "files.redirect: path contains a symlink component", joined
                )
            finally:
                if link.is_symlink():
                    link.unlink()

    def test_symlink_component_is_detected_portably(self) -> None:
        """Symlink rejection must trigger even where symlinks cannot exist.

        Runs the auditor in-process so the ``Path.is_symlink`` patch is
        visible to the code under test.
        """
        module = _load_auditor()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _complete_manifest(root)
            manifest_path = root / "docs/e0/freeze-manifest.json"
            with mock.patch.object(Path, "is_symlink", return_value=True):
                ok, gaps, _checked = module.audit(manifest_path, root)
        self.assertFalse(ok)
        self.assertTrue(
            any("symlink component" in gap for gap in gaps),
            f"a mocked symlink component must be reported; got: {gaps}",
        )

    # ---- git-unreachable ingestion commit (fail closed) --------------------
    def test_git_unreachable_ingestion_commit_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = _complete_manifest(root)
            shutil.rmtree(root / ".git")  # simulate git-less audit environment
            manifest_path = _write(
                root, "docs/e0/freeze-manifest.json", json.dumps(manifest, indent=2)
            )
            result = _run(
                "--manifest", str(manifest_path), "--root", str(root), "--json"
            )
            self.assertEqual(result.returncode, 1, result.stdout)
            gaps = json.loads(result.stdout)["gaps"]
            joined = "\n".join(gaps)
            self.assertIn("cannot be verified", joined)
            self.assertIn("no git repository or git binary", joined)

    # ---- frozen-file sizes -------------------------------------------------
    def test_file_size_missing_is_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            manifest["files"]["queries"].pop("size_bytes")

        _, gaps = self._run_complete(mutate)
        self.assertIn("files.queries.size_bytes is missing", "\n".join(gaps))

    def test_file_size_mismatch_is_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            manifest["files"]["queries"]["size_bytes"] = (
                manifest["files"]["queries"]["size_bytes"] + 1
            )

        _, gaps = self._run_complete(mutate)
        self.assertIn("files.queries: size_bytes mismatch", "\n".join(gaps))

    def test_file_size_type_is_enforced(self) -> None:
        for bad in (True, 1.5, "12", -1):
            _, gaps = self._run_complete(
                lambda m, r, value=bad: m["files"]["queries"].__setitem__(
                    "size_bytes", value
                )
            )
            self.assertIn(
                "files.queries.size_bytes must be a non-negative integer",
                "\n".join(gaps),
                repr(bad),
            )

    # ---- corpus identity value formats -------------------------------------
    def test_invalid_release_date_is_rejected(self) -> None:
        for bad in ("not-a-date", "2026-13-40", "01/29/2026"):
            _, gaps = self._run_complete(
                lambda m, r, value=bad: m["corpus"].__setitem__("release_date", value)
            )
            self.assertIn(
                "corpus.release_date must be an ISO 8601 date", "\n".join(gaps), repr(bad)
            )

    def test_invalid_retrieved_at_is_rejected(self) -> None:
        for bad in ("yesterday-ish", "2026-12-26 99:00:00"):
            _, gaps = self._run_complete(
                lambda m, r, value=bad: m["corpus"].__setitem__(
                    "retrieved_at_utc", value
                )
            )
            self.assertIn(
                "corpus.retrieved_at_utc must be an ISO 8601 UTC timestamp",
                "\n".join(gaps),
                repr(bad),
            )

    def test_invalid_source_url_is_rejected(self) -> None:
        for bad in ("definitely not a url", "ftp://example.com/pubmed", "https://"):
            _, gaps = self._run_complete(
                lambda m, r, value=bad: m["corpus"].__setitem__("source_url", value)
            )
            self.assertIn(
                "corpus.source_url must be an http(s) URL", "\n".join(gaps), repr(bad)
            )

    # ---- query-count and coverage accounting -------------------------------
    def test_bool_query_counts_are_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            manifest["evaluation"]["eligible_query_count"] = True
            manifest["evaluation"]["target_query_count"] = True

        _, gaps = self._run_complete(mutate)
        joined = "\n".join(gaps)
        self.assertIn("eligible_query_count must be a non-negative integer", joined)
        self.assertIn("target_query_count must be a non-negative integer", joined)

    def test_missing_coverage_fields_are_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            manifest["evaluation"]["judgment_coverage"] = {"pooled_records": 96}

        _, gaps = self._run_complete(mutate)
        joined = "\n".join(gaps)
        for field in (
            "records_with_two_initial_judgments",
            "adjudicated_disagreements",
            "queries_with_adjudicated_relevant_record",
            "pool_definition_at_freeze",
        ):
            self.assertIn(field, joined, field)

    def test_label_sum_mismatch_is_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            manifest["evaluation"]["judgment_coverage"]["final_labels"] = {
                "R": 80,
                "N": 5,
                "U": 6,
            }

        _, gaps = self._run_complete(mutate)
        self.assertIn("final_labels sum (91) != pooled_records (96)", "\n".join(gaps))

    def test_coverage_exceeds_population_is_rejected(self) -> None:
        def mutate(manifest: dict, root: Path) -> None:
            coverage = manifest["evaluation"]["judgment_coverage"]
            coverage["adjudicated_disagreements"] = 200

        _, gaps = self._run_complete(mutate)
        self.assertIn(
            "adjudicated_disagreements exceeds records_with_two_initial_judgments",
            "\n".join(gaps),
        )


if __name__ == "__main__":
    unittest.main()

"""Tests for scripts/manifest_audit.py — the read-only freeze identity audit.

Includes the negative cases demanded by the 2026-12-28 PR review: placeholder
checksums, non-integer sizes, malformed commits, missing/unverifiable sign-off
records and incomplete gate evidence must all be rejected (fail closed).
"""
from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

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


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _gate_items(**overrides: str) -> list[dict[str, str]]:
    items = []
    for gid in range(1, 15):
        item = {"id": gid, "evidence": f"evidence-{gid}", "verified_by": "owner"}
        item.update(overrides)
        items.append(item)
    return items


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
            "ingestion_commit": "0" * 40,
        },
        "files": {
            "queries": {"path": "docs/e0/queries.csv", "sha256": _sha(queries)},
            "judgments": {"path": "docs/e0/judgments.csv", "sha256": _sha(judgments)},
        },
        "evaluation": {
            "eligible_query_count": 50,
            "target_query_count": 50,
            "judgment_coverage": {"pooled_records": 96},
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


if __name__ == "__main__":
    unittest.main()

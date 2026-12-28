"""Tests for scripts/manifest_audit.py — the read-only freeze identity audit."""
from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPT = REPO_ROOT / "scripts" / "manifest_audit.py"


def _run(*argv: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT), *argv], check=False, capture_output=True, text=True
    )


def _write(root: Path, relative: str, body: str) -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


def _manifest(files: dict[str, str]) -> dict:
    return {
        "protocol_version": "0.1",
        "evaluation_set_version": "e0-v1",
        "status": "frozen_pending_independent_signoff",
        "corpus": {
            "release_name": "pubmed26",
            "release_date": "2026-01-29",
            "source_url": "https://ftp.ncbi.nlm.nih.gov/pubmed/baseline/",
            "retrieved_at_utc": "2026-12-26T07:38:38Z",
            "size_bytes": 123456789,
            "published_checksum": {"algorithm": "md5-per-file", "value": "d41d..."},
            "local_checksum": {"algorithm": "sha256-per-file", "value": "abc..."},
            "ingestion_commit": "deadbeef1234",
        },
        "files": {
            name: {"path": path, "sha256": hashlib.sha256(body.encode()).hexdigest()}
            for name, (path, body) in files.items()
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
                    "protocol_sha256": "0" * 64,
                    "verdict": "approve",
                }
            ],
            "management_attestation": {
                "attested_by": "Project owner",
                "verdict": "attested",
            },
        },
    }


class TestManifestAudit(unittest.TestCase):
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
        self.assertIn("signoff.independent_signoffs is empty", joined)
        self.assertIn("signoff.management_attestation is missing", joined)

    def test_complete_synthetic_manifest_passes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            _write(root, "docs/e0/queries.csv", "query_id,text\nq1,diabetes\n")
            _write(root, "docs/e0/judgments.csv", "query_id,pmid,label\nq1,42,R\n")
            manifest = _manifest(
                {
                    "queries": ("docs/e0/queries.csv", "query_id,text\nq1,diabetes\n"),
                    "judgments": ("docs/e0/judgments.csv", "query_id,pmid,label\nq1,42,R\n"),
                }
            )
            manifest_path = _write(
                root, "docs/e0/freeze-manifest.json", json.dumps(manifest, indent=2)
            )
            result = _run("--manifest", str(manifest_path), "--root", str(root), "--json")
            self.assertEqual(result.returncode, 0, result.stdout)
            report = json.loads(result.stdout)
            self.assertTrue(report["ok"])
            self.assertEqual(report["gaps"], [])

    def test_tampered_frozen_file_is_detected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            body = "query_id,text\nq1,diabetes\n"
            _write(root, "docs/e0/queries.csv", body)
            manifest = _manifest({"queries": ("docs/e0/queries.csv", body)})
            manifest_path = _write(
                root, "docs/e0/freeze-manifest.json", json.dumps(manifest, indent=2)
            )
            # Tamper after freezing.
            _write(root, "docs/e0/queries.csv", "query_id,text\nq1,shmarketing\n")
            result = _run("--manifest", str(manifest_path), "--root", str(root))
            self.assertEqual(result.returncode, 1)
            self.assertIn("sha256 mismatch", result.stdout)
            self.assertIn("files.queries", result.stdout)

    def test_missing_manifest_exits_structural_error(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            result = _run(
                "--manifest", str(Path(directory) / "absent.json"), "--json"
            )
            self.assertEqual(result.returncode, 2)
            report = json.loads(result.stdout)
            self.assertFalse(report["ok"])
            self.assertIn("not found", report["gaps"][0])


if __name__ == "__main__":
    unittest.main()

"""Tests for the SPARK Run Capsule reproducibility layer."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from spark.run_capsule import create_capsule, verify_capsule


class TestRunCapsule(unittest.TestCase):
    def test_create_and_verify_sources_and_model_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "source.xml.gz").write_bytes(b"source-release")
            (root / "model.bin").write_bytes(b"pinned-model")
            manifest = root / "run.capsule.json"
            capsule = create_capsule(
                manifest,
                inputs=["source.xml.gz"],
                artifacts=["model.bin"],
                config={"engine": "lexical", "top_k": 100},
                evaluation_id="E0-pilot",
                code_revision="abc123",
            )
            self.assertEqual(capsule["schema"], "spark.run-capsule/v1")
            self.assertTrue(verify_capsule(manifest)["valid"])
            self.assertEqual(verify_capsule(manifest)["verified_files"], 2)

    def test_capsule_uses_relative_paths_for_sibling_data_folder(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / "data"
            output = root / "out"
            data.mkdir()
            output.mkdir()
            source = data / "corpus.xml.gz"
            source.write_bytes(b"corpus")
            manifest = output / "run.capsule.json"
            capsule = create_capsule(manifest, inputs=[source])
            self.assertEqual(capsule["sources"][0]["path"], "../data/corpus.xml.gz")
            # Sibling paths are a deliberate portability feature, but the
            # default verification no longer trusts them; opt in explicitly.
            self.assertFalse(verify_capsule(manifest)["valid"])
            self.assertIn(
                "path_escape",
                {item["status"] for item in verify_capsule(manifest)["issues"]},
            )
            self.assertTrue(
                verify_capsule(manifest, allow_outside_paths=True)["valid"]
            )

    def test_source_tampering_is_detected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.xml"
            source.write_bytes(b"original")
            manifest = root / "capsule.json"
            create_capsule(manifest, inputs=[source])
            source.write_bytes(b"tampered")
            result = verify_capsule(manifest)
            self.assertFalse(result["valid"])
            self.assertIn("hash_mismatch", {item["status"] for item in result["issues"]})

    def test_manifest_tampering_is_detected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.xml"
            source.write_bytes(b"original")
            manifest = root / "capsule.json"
            create_capsule(manifest, inputs=[source])
            payload = json.loads(manifest.read_text(encoding="utf-8"))
            payload["config"]["top_k"] = 999
            manifest.write_text(json.dumps(payload), encoding="utf-8")
            self.assertFalse(verify_capsule(manifest)["valid"])

    def test_missing_inputs_and_non_json_config_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaises(ValueError):
                create_capsule(root / "capsule.json", inputs=[])
            source = root / "source.xml"
            source.write_bytes(b"source")
            with self.assertRaises(ValueError):
                create_capsule(root / "capsule.json", inputs=[source], config={"bad": float("nan")})

    def test_outside_paths_are_escaped_by_default_and_unlocked_explicitly(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source.xml"
            source.write_bytes(b"source")
            manifest = root / "caps" / "run.capsule.json"
            create_capsule(manifest, inputs=[source])
            default = verify_capsule(manifest)
            self.assertFalse(default["valid"])
            self.assertEqual(
                {item["status"] for item in default["issues"]}, {"path_escape"}
            )
            unlocked = verify_capsule(manifest, allow_outside_paths=True)
            self.assertTrue(unlocked["valid"])
            self.assertEqual(unlocked["verified_files"], 1)


if __name__ == "__main__":
    unittest.main()

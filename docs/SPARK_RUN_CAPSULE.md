# SPARK Run Capsule

**A portable chain-of-custody record for every benchmark and retrieval run.**

A Run Capsule records the exact source files, model/index artifacts, retrieval configuration, evaluation identifier, code revision and runtime identity used by an experiment. It hashes inputs in streaming chunks and writes a canonical JSON manifest with its own SHA-256 fingerprint.

## Why it is a SPARK capability

A metric without corpus identity, model identity and configuration is not reproducible. A Run Capsule makes the experiment's inputs inspectable before a score can be compared. It complements E0; it does not create relevance judgments or certify scientific validity.

## Python API

```python
from spark.run_capsule import create_capsule, verify_capsule

create_capsule(
    "out/e0-run.capsule.json",
    inputs=["data/pubmed-baseline.xml.gz"],
    artifacts=["models/biomedical-encoder/weights.safetensors"],
    config={"channel": "lexical", "top_k": 100},
    evaluation_id="E0-v1",
    code_revision="git-commit-sha",
)
report = verify_capsule("out/e0-run.capsule.json")
assert report["valid"], report["issues"]
```

## Guarantees and limits

- Files are streamed through SHA-256; they are not loaded into memory or copied.
- The capsule detects edits to its manifest, sources and listed artifacts.
- Paths are stored relative to the capsule directory when possible; otherwise absolute paths are retained.
- The capsule is an integrity manifest, **not a digital signature**. It does not prove who created it or when.
- It does not fetch data, models, dependencies or network resources.
- Include corpus release metadata and the official publisher checksum in `config` or the run's metadata record.
- Re-run verification after moving a capsule and its referenced files; external absolute paths remain machine-specific.

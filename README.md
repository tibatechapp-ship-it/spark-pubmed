# SPARK — Scientific Retrieval & Evidence Engine

**SPARK turns biomedical literature into traceable, reproducible search results.**

SPARK is a Python-first research retrieval engine. It ingests source records, indexes them, retrieves candidates through replaceable search channels, combines rankings, and preserves the exact provenance needed to inspect every result.

> **Current delivery:** Python core and optional capability adapters. The evaluation benchmark is not frozen; full-corpus performance and scientific validity are not claimed.

## The SPARK system

| Capability | What it does | Current state |
|---|---|---|
| **SPARK Intake** | Streaming PubMed XML/GZIP ingestion | Implemented baseline |
| **SPARK Index** | SQLite document storage and FTS5 indexing | Implemented baseline |
| **SPARK Recall** | Lexical BM25 retrieval; OR-relaxed default (E1), strict AND and narrow opt-in | Implemented; E0 independent sign-off pending |
| **SPARK PubMed** | Bounded metadata-only E-utilities search (esearch + esummary) | Implemented; no corpus download, no execution |
| **SPARK Concepts** | Staged MeSH ingestion and exact-term expansion | Implemented; release-scale validation pending |
| **SPARK Vector** | Dense-vector search | Optional FAISS adapter |
| **SPARK Fusion** | Weighted Reciprocal Rank Fusion with per-channel rank/score trace | Implemented |
| **SPARK Rerank** | Bounded Cross-Encoder reranking | Optional local adapter |
| **SPARK Evidence** | SHA-256 integrity and exact abstract quote offsets | Implemented baseline |
| **SPARK Capsule** | Experiment manifest covering source, model, config and code revision | Implemented; CI verification pending |
| **SPARK Bridge** | MCP registry metadata discovery | Metadata-only; no server installation or execution |
| **SPARK Evaluate** | Independent relevance and resource evaluation | Protocol drafted; e0-v1 set frozen pending independent sign-off; E0 not frozen for measurement |
| **SPARK Runtime** | Reproducible offline container execution | Smoke-tested; full workload proof pending |

See [SPARK Capability Architecture](docs/SPARK_CAPABILITY_ARCHITECTURE.md) for boundaries, delivery states and acceptance gates.

## Python interface

- Distribution: `spark-retrieval`
- Import namespace: `spark`
- Command: `spark` (also runnable as `python -m spark`)
- Core support: Python 3.12–3.15
- Core dependencies: Python standard library; optional capabilities are installed explicitly.

```bash
python -m pip install -e .
python -m pip install -e '.[mcp]'
python -m pip install -e '.[semantic]'
python -m pip install -e '.[vector]'
python -m pip install -e '.[retrieval]'
```

### Core workflow

```bash
# Production feed (default): --db is a snapshot-store ROOT directory
spark ingest path/to/pubmed26n0001.xml.gz --db out/store
spark update path/to/pubmed26n0002.xml.gz --store out/store
spark search "heart failure" --db out/store --limit 100

# Ad-hoc single database: opt out of the coordinator with --legacy
spark ingest path/to/pubmed.xml.gz --db out/spark.db --legacy
spark mesh-ingest path/to/desc.xml --db out/spark.db --dictionary-version 2026a
spark search "heart failure" --db out/spark.db --limit 100
spark search "heart failure" --db out/spark.db --match-mode and  # frozen baseline reproduction
spark search "Heart Diseases" --db out/spark.db --mesh-expand
spark pubmed-search "heart failure" --limit 20
spark verify-evidence 123 --quote "exact source text" --db out/spark.db
spark evaluate --rankings out/rankings.json --judgments out/judgments.json
spark evaluate-trec --runfile out/run.trec --qrels out/qrels.txt
spark validate-e0 docs/e0/queries.template.csv
spark baseline-manifest --year 2026 --md5-sample 5
spark mcp-search "biomedical"
```

Default matching is the adopted E1 OR-relaxed policy (`docs/adr/ADR-0004-e1-or-default.md`): on the frozen e0-v1 pilot it raised MRR@10 from 0.04 to 0.463 (bootstrap 95% CI 0.350–0.578) and eliminated all 39 zero-result queries, with one disclosed P@10 regression event (e0q018). `--match-mode and` reproduces the frozen strict baseline byte-identically; `--match-mode narrow` exposes the measured-but-not-adopted E4 policy. With `--mesh-expand` the default resolves to strict `and`. The e0-v1 evaluation set is frozen pending independent sign-off (`docs/e0/signoff/`); the protocol itself remains a draft and E0 is not frozen for measurement; no full-corpus quality claim is made.

MeSH data must be staged from an official release with its matching DTD. `pubmed-search` retrieves metadata only through the NCBI E-utilities API; results are candidate records for later verification, never evidence, and no corpus download or content execution happens. Set `SPARK_PUBMED_API_KEY` to use your own NCBI API key for the published rate limits; HTTPS origin, timeout and response-size caps are enforced from the runtime settings. MCP search retrieves metadata only; it does not authorize downloading, installing or executing a server. `evaluate-trec` scores TREC runfiles with trec_eval-convention metrics and a freeze manifest; `validate-e0` enforces the E0 query-freeze criteria against the populated template; `baseline-manifest` records the official NLM baseline release identity (metadata and MD5 sidecar samples only — it never downloads corpus files). `validate-e0-judgments` enforces the judgment-side freeze criteria (two initial assessments, adjudication consistency, per-query relevant coverage). The frozen e0-v1 evaluation set lives in `docs/e0/`: `queries.csv` (50 eligible queries across 10 topic strata), `judgments.csv` (96 anchor records with two initial assessments and 12 adjudications), `candidate_pool.csv` and `freeze-manifest.json` (status: frozen pending independent sign-off; limitations disclosed in its change log).

`spark ingest` **defaults to the coordinator** (ADR-0002): `--db` is a snapshot-store root directory, and the run plans one decision per file against the ingest journal, re-verifies every source SHA-256 fingerprint immediately before its bytes are applied, runs the validation gate and promotes an immutable snapshot generation under a cross-process lock. `spark update` is the multi-file coordinator entry point for ordered production feeds. Pass `--legacy` to `spark ingest` to write a plain single SQLite database instead (no snapshots, journal or validation gate); that path is transitional and carries no ordering guarantees. `mesh-ingest` performs an atomic dictionary replacement — descriptors absent from the incoming release are removed — and `--dictionary-version` records the release identity while rejecting an older version than the stored one.

## Technical asset inventory

The technology-only inventory, machine-readable catalog, source references, reuse dispositions, and verification gates are maintained in [docs/TECHNICAL_ASSETS.md](docs/TECHNICAL_ASSETS.md). The inventory does not select an engine or authorize dependency adoption.

The competitive landscape — comparable open-source and commercial projects, their capabilities, SPARK's honest positioning, and per-project reuse decisions — is tracked in [docs/COMPETITIVE_LANDSCAPE.md](docs/COMPETITIVE_LANDSCAPE.md).

## Reuse philosophy

SPARK does not rebuild mature engines. It integrates established parsers, lexical indexes, biomedical encoders, vector search and ranking methods through Python adapters. Each optional component must pass version, license, offline, security, resource and quality gates before it can become part of a supported profile.

All SPARK-owned executable logic, orchestration, tests and adapters are Python. Third-party engines may use other languages internally; they remain pinned dependencies behind Python interfaces. Declarative formats such as TOML, YAML, JSON, XML and Dockerfiles are not application implementation languages.

## Reproducibility and safety

- Preserve source release identity, checksums and stable identifiers.
- Keep source records separate from derived indexes and model artifacts.
- Make empty, malformed or partial imports visible.
- Load local model files only; do not enable remote custom code.
- Treat MCP registry entries and tool descriptions as untrusted data.
- Do not infer scientific claim support from ranking, matching text or citation identity.
- Reject XML prologs that declare internal DTD entities (entity-expansion / billion-laughs defence)
  before any byte reaches the parser; the public NLM external `DOCTYPE` remains accepted.
- Keep the HTTP API on loopback unless a bearer token and an explicit public-bind opt-in are set.

### Known platform constraints

- Snapshot cross-process locking uses `fcntl.flock` (POSIX). On platforms without `fcntl` the lock
  degrades to a warned no-op; single-writer operation must then be enforced externally. CI runs on
  Linux only.
- The XML prolog guard accepts ASCII-compatible (UTF-8) and BOM-marked UTF-16 prologs; other
  encodings fail closed.
- The decompression cap bounds gzip output, not parser-level amplification; the entity guard is
  the control that bounds the latter.

## Evaluation status

E0 defines independent query authoring, dual relevance judgments, adjudication, pooled evaluation and metric denominator rules. Templates are not a populated benchmark. No retrieval-quality claim is valid until E0 is completed and frozen.

## Reproducible experiment capsules

Create a content-addressed record of the exact source and model artifacts used by a run:

```bash
spark capsule create --input data/pubmed.xml.gz --artifact models/encoder.bin --config-json '{"channel":"lexical","top_k":100}' --evaluation-id E0-v1 --revision GIT_SHA --output out/run.capsule.json
# inputs outside the capsule folder need this flag; use it only for trusted manifests
spark capsule verify out/run.capsule.json --allow-outside-paths
```

The verifier checks the capsule digest and every referenced file. A capsule is an integrity record, not a digital signature. See [SPARK Run Capsule](docs/SPARK_RUN_CAPSULE.md).

## Local HTTP API

```bash
spark serve --db out/store                      # loopback only, no token required
SPARK_API_TOKEN=... spark serve --db out/store  # bearer token enforced on /v1 and /ready
SPARK_API_TOKEN=... spark serve --db out/store --host 0.0.0.0 --allow-public-bind
```

The server is read-only. Non-loopback binds are refused unless `--allow-public-bind` is passed
**and** a token is present in the environment variable named by `--auth-token-env`
(default `SPARK_API_TOKEN`); tokens are never accepted as command-line arguments. Requests are
rate-limited per client (`--rate-limit-per-minute`, default 600), served by a bounded worker pool
(`--max-concurrent-requests`, default 16) and subject to socket timeouts (`--request-timeout`,
default 30s). `/health` stays unauthenticated for container probes.

## Docker

Build with `docker build -t spark-retrieval:local .`. The runtime is designed for non-root, read-only and no-network operation. Stage source data under `./data` and outputs under `./out`. Full-corpus offline execution remains a release gate.

## Source data and attribution

PubMed and MeSH are provided by the U.S. National Library of Medicine. Follow current source-data policies and article-level reuse licenses. SPARK is independent and is not an NLM product or endorsement.

## Project license

SPARK is released under the MIT License (see [LICENSE](LICENSE)). Third-party packages, model weights and datasets follow their own licenses; see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) and the technical asset register.

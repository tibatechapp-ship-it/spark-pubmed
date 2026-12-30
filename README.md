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
| **SPARK Fusion** | Weighted Reciprocal Rank Fusion with per-channel rank/score trace (`spark.retrieval.reciprocal_rank_fusion` / `explain_fusion`) | Wired end-to-end: `spark.hybrid.hybrid_search` fuses the lexical channel with the optional dense-vector channel through weighted RRF (CLI: `spark search --vector-index ... --vector-model ...`); vector generations are SHA-256-bound to the lexical corpus identity. No hybrid quality claim is made — a measured evaluation on independent data remains pending |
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
spark ingest path/to/pubmed.xml.gz --db out/spark.db
spark update path/to/pubmed25n0001.xml.gz --store out/store
spark mesh-ingest path/to/desc.xml --db out/spark.db --dictionary-version 2026a
spark notices-backfill source/pubmed26n0001.xml.gz --db out/spark.db  # re-extract editorial notices for pre-feature databases
spark search "heart failure" --db out/spark.db --limit 100
spark search "heart failure" --db out/spark.db --match-mode and  # frozen baseline reproduction
spark search "Heart Diseases" --db out/spark.db --mesh-expand
spark search "heart failure" --db out/spark.db \
  --vector-index out/vectors.faiss --vector-model models/encoder \
  --fusion-k 60 --rerank-model models/reranker --rerank-top-k 20  # unified hybrid path
spark hybrid-search "heart failure" --db out/spark.db --limit 20   # same unified module, offline pipeline surface (--segment-index, --mesh-phrases/--mesh-descendants, --rrf-k)
spark task-run --questions questions.jsonl --db out/spark.db --output answers.jsonl \
  --segment-index out/segments   # end-to-end task contract: validated JSONL in, unified retrieval, validated answers out
python scripts/build_vector_channel.py --db out/spark.db \
  --model-path models/encoder --output out/vectors.faiss  # build the vector generation
spark pubmed-search "heart failure" --limit 20
spark verify-evidence 123 --quote "exact source text" --db out/spark.db
spark evaluate --rankings out/rankings.json --judgments out/judgments.json
spark evaluate-trec --runfile out/run.trec --qrels out/qrels.txt
spark validate-e0 docs/e0/queries.template.csv
spark baseline-manifest --year 2026 --md5-sample 5
spark mcp-search "biomedical"
```

Default matching is the adopted E1 OR-relaxed policy (`docs/adr/ADR-0004-e1-or-default.md`). On the frozen e0-v1 pilot slice (50 queries, 96 judged anchors, targeted 520-document corpus — not a full-corpus baseline):

- **Baseline (strict AND):** MRR@10 = 0.040; 39 of 50 queries returned zero results.
- **Adopted E1 OR-relaxed:** MRR@10 = 0.5035 (paired-query bootstrap 95% CI 0.3906–0.6184, 10,000 resamples, seed 20261227) — an improvement of **+0.4635** over the baseline; all 39 zero-result queries were eliminated.
- One disclosed P@10 regression event (e0q018) under the `unjudged_excluded` policy: 1.0 → 0.5 (verified against the frozen rankings and judgments). Under the binary top-10 policy the same query is unchanged (0.1 on both arms), and no query regresses on MRR@10 or macro Recall@100 — the aggregate the frozen E1 artifacts recorded under the pre-fix key `pooled_recall`; current code reports both `macro_recall` (unweighted per-query mean) and a true `pooled_recall` (pooled denominator). The event is disclosed, not suppressed (see ADR-0004).
- The corrected figures were verified by recomputing MRR@10 directly from the frozen rankings and judgments; the superseded `bootstrap_ci.json` point estimate (0.463468) matched no committed artifact and has been regenerated with its method documented in-file.

**Independent-qrels evidence (condensed pool).** The corrected TREC CDS 2015/2016 run (`docs/e0/results/trec-cds-pmc-mapped/summary.json`, real official qrels after PMCID→PMID mapping) measures the lexical arms on a **condensed pool**: the corpus contains only the judged PubMed title/abstract records (~46k for cds2015), not the open full-text literature official participants indexed. The script discloses this itself. Under that measurement, `porter-or` reaches MRR@10 = 0.469 (cds2015, 30 topics) and 0.563 (cds2016, 20 topics) with Recall@100 ≈ 0.08–0.11 — a self-baseline on official judgments, explicitly **not comparable** with official full-text runs. Strict AND modes return zero results on these long topic statements by design. What remains unproven: an open-corpus evaluation (full PubMed baseline), BioASQ, and any hybrid/semantic arm.

`--match-mode and` reproduces the frozen strict baseline byte-identically; `--match-mode narrow` exposes the measured-but-not-adopted E4 policy. With `--mesh-expand` the default resolves to strict `and`. The e0-v1 evaluation set is frozen pending independent sign-off (`docs/e0/signoff/`); the protocol itself remains a draft and E0 is not frozen for measurement; no full-corpus quality claim is made.

The unified hybrid path (`spark.hybrid.hybrid_search`, exposed as both `spark search --vector-index` and the standalone `spark hybrid-search` command) runs the lexical channel always and the dense-vector channel optionally, fuses both rankings with weighted reciprocal-rank fusion, and returns each result with its per-channel rank trace. Corpus binding is fail closed for every file-based channel: a vector generation is only loadable against a database whose SHA-256 corpus identity (ordered `pmid`/`content_sha256` stream) matches the identity recorded when the generation was saved (`scripts/build_vector_channel.py` writes that identity), and a segment index built over different corpus bytes is refused before it can rank — the database identity is computed and pinned to the `--segment-index` manifest before any query runs. The fusion window is bounded (`candidate_depth`, max 200 per channel) and reranking reuses the bounded local cross-encoder adapter. With no `--vector-index` the command stays byte-identical to the lexical path. No hybrid quality claim is made: the wiring is implemented and deterministic, its retrieval quality is unmeasured until an evaluation on independent data is completed.

`spark task-run` is the end-to-end task-contract path: it validates the whole questions JSONL before any retrieval runs, retrieves through the unified hybrid path (with the optional `--segment-index` corpus-bound to `--db`), independently proves every answered `doc_id` exists in the answer database, validates each answer through the contract (`spark.task_contract`), and writes the answers file only after every question passed — a failed run leaves no output behind, and an existing output is never overwritten. The empty-result policy is pinned: strict by default (a question that matches nothing fails the run); `--allow-empty-result` is the explicit permissive opt-in that records `"status": "no_match"`.

MeSH data must be staged from an official release with its matching DTD. `pubmed-search` retrieves metadata only through the NCBI E-utilities API; results are candidate records for later verification, never evidence, and no corpus download or content execution happens. Set `SPARK_PUBMED_API_KEY` to use your own NCBI API key for the published rate limits; HTTPS origin, timeout and response-size caps are enforced from the runtime settings. MCP search retrieves metadata only; it does not authorize downloading, installing or executing a server. `evaluate-trec` scores TREC runfiles with trec_eval-convention metrics and a freeze manifest; `validate-e0` enforces the E0 query-freeze criteria against the populated template; `baseline-manifest` records the official NLM baseline release identity (metadata and MD5 sidecar samples only — it never downloads corpus files). `validate-e0-judgments` enforces the judgment-side freeze criteria (two initial assessments, adjudication consistency, per-query relevant coverage). The frozen e0-v1 evaluation set lives in `docs/e0/`: `queries.csv` (50 eligible queries across 10 topic strata), `judgments.csv` (96 anchor records with two initial assessments and 12 adjudications), `candidate_pool.csv` and `freeze-manifest.json` (status: frozen pending independent sign-off; limitations disclosed in its change log).

`spark update` is the full coordinator path that `spark ingest` deliberately bypasses: it plans one decision per file against the ingest journal, re-verifies every source SHA-256 fingerprint immediately before its bytes are applied, runs the validation gate and promotes an immutable snapshot generation under a cross-process lock. Use it for production feeds; keep `spark ingest` for ad-hoc single-file imports into a standalone database. `mesh-ingest` performs an atomic dictionary replacement — descriptors absent from the incoming release are removed — and `--dictionary-version` records the release identity while rejecting an older version than the stored one.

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

## Evaluation status

E0 defines independent query authoring, dual relevance judgments, adjudication, pooled evaluation and metric denominator rules. Templates are not a populated benchmark. No retrieval-quality claim is valid until E0 is completed and frozen.

**E0 status: pending independent sign-off.** CI runs `scripts/manifest_audit.py` in report-mode (`e0-audit` job, `e0-report.json` artifact) and records a reproducible benchmark smoke (`bench-smoke` job, `bench.json` artifact). The audit becomes a blocking gate only after independent sign-off; see [E0 sign-off gate](docs/e0/signoff/README.md#ci-integration).

## Reproducible experiment capsules

Create a content-addressed record of the exact source and model artifacts used by a run:

```bash
spark capsule create --input data/pubmed.xml.gz --artifact models/encoder.bin --config-json '{"channel":"lexical","top_k":100}' --evaluation-id E0-v1 --revision GIT_SHA --output out/run.capsule.json
# inputs outside the capsule folder need this flag; use it only for trusted manifests
spark capsule verify out/run.capsule.json --allow-outside-paths
```

The verifier checks the capsule digest and every referenced file. A capsule is an integrity record, not a digital signature. See [SPARK Run Capsule](docs/SPARK_RUN_CAPSULE.md).

## Docker

Build with `docker build -t spark-retrieval:local .`. The runtime is designed for non-root, read-only and no-network operation. Stage source data under `./data` and outputs under `./out`. Full-corpus offline execution remains a release gate.

## Source data and attribution

PubMed and MeSH are provided by the U.S. National Library of Medicine. Follow current source-data policies and article-level reuse licenses. SPARK is independent and is not an NLM product or endorsement.

## Project license

SPARK is proprietary software, individually developed and owned by Maged AlGobati, subject to applicable law. All rights in original SPARK code and project materials are reserved. Copying, modifying, adapting, redistributing, sublicensing, publishing, or commercial use of SPARK-owned materials requires prior written permission or a separate written license from the rights holder. Public and open-source dependencies, datasets, publications, and other third-party materials are excluded from SPARK ownership and remain governed by their respective licenses and terms. See [LICENSE](LICENSE) and [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).

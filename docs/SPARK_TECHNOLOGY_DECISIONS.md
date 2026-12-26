# SPARK — Technology Decisions and Reuse Register

**Review date:** 2026-12-26  
**Status:** candidates and decisions only; no new dependency adoption authorized.  
**Selection rule:** E0 and E1 evidence outrank popularity, benchmark claims from other datasets, and feature lists.

| Technology / asset | Role | Maturity and compatibility evidence | License/access | SPARK decision | Integration and acceptance |
|---|---|---|---|---|---|
| Python 3.12–3.15 | Core runtime | Current CI matrix passes on all four versions in PR #10 | PSF | Keep core support; optional extras may have narrower support | Maintain matrix; test package build and CLI on every supported minor |
| ElementTree | Streaming XML parser | Already used in core; no added dependency | Python | Keep as baseline until DTD/fixture requirements prove a reason to replace | Add DTD/version validation strategy, malformed/truncated and memory tests |
| lxml | XML parsing/DTD validation candidate | Mature native parser; native wheel/build footprint varies by platform | BSD-style; verify exact release | Candidate, not selected | Compare parser correctness/memory; disable network/entity resolution; pin DTD locally |
| SQLite + FTS5 | Embedded record store and lexical baseline | Present in core; FTS5 supports BM25 and Unicode61 tokenizer | SQLite project terms | Keep as E1 baseline; do not replace before frozen comparison | Verify FTS5 enabled, tokenization fixtures, WAL/concurrency, integrity and full corpus metrics |
| Tantivy Python bindings | Alternative lexical engine | PyPI metadata reviewed 2026-12-26: Python >=3.11; current release dated 2026-10-22 | MIT | Benchmark candidate only | Test Python 3.12–3.15 wheels/build, schema, update/delete, memory, offline wheelhouse and E0 quality |
| Apache Lucene 10.6.1 | Mature inverted index/BM25 alternative | Official latest release shown 2026-12-08; JVM-based | Apache-2.0 | Benchmark candidate only; operationally heavier | Pin JDK and Lucene; compare analyzer parity, build/query throughput, index size, packaging |
| Sentence Transformers 6.3.0 | Embedding and Cross-Encoder API | PyPI latest shown 2026-11-11; classifiers listed through Python 3.14; recommends PyTorch 2.2+ and Transformers 5.x | Apache-2.0 | Keep optional and exclude Python 3.15 until wheels/runtime pass | Lock full transitive graph; local-only model load; offline CPU test; cold/warm latency and RAM |
| MedCPT query/article encoders | Biomedical dense retrieval | Purpose-built query and article encoders trained for PubMed search; 768-dimensional embeddings in published example | Model card: public-domain; verify every artifact | Preferred biomedical candidate for E0 comparison, not adopted | Pin model revision and tokenizer hashes; encode corpus; compare Recall@100/MRR/nDCG vs lexical baseline |
| MedCPT Cross-Encoder | Biomedical reranking | Separate second-stage model in published architecture | Model card: public-domain; verify exact files | Preferred reranker candidate after dense retrieval comparison | Cap candidates; compare nDCG/MRR gain, P95 latency, CPU/RAM |
| FAISS CPU 1.16.1 | Exact/ANN vector search | PyPI release dated 2026-12-04; metadata says Python >=3.10; inspected wheels cover cp310–cp314, with no cp315 wheel found | MIT AND BSD-3-Clause; PyPI release showed no provenance | Keep Flat exact reference on supported Python; no 3.15 extra until wheel compatibility is proven | Add wheel hash/provenance, index+ID manifest, update/delete and exact recall tests |
| HNSW / IVF / PQ | Approximate vector indexes | Established algorithm families with memory/recall trade-offs | Implementation-specific | Later comparison only | Compare against Flat exact ground truth; report Recall@k, latency, RAM, index size and update behavior |
| RRF | Rank fusion | Standard deterministic fusion method; current helper exists | Algorithm; implementation license applies | Keep method; no weights selected | Typed channel outputs; dedupe; freeze constants/weights; trace every contribution |
| ir-measures | Independent IR metric cross-check | Provides standardized measures including nDCG, P@k and judged coverage | Check exact package release/license before pinning | Add as dev/evaluation extra only after E0 design review | Compare outputs with SPARK metrics on hand-calculated fixtures |
| Official MeSH XML/RDF | Medical vocabulary and relations | NLM publishes annual descriptor/qualifier XML and daily SCR/RDF updates | NLM terms; review reuse conditions | Required terminology source; expand importer lifecycle | Match DTD/release; descriptors, qualifiers, SCR; stable UI/tree IDs; daily delta and rollback |
| DuckDB 2.0 | Local analytical SQL | Current stable docs show Python >=3.11 | MIT | Optional evaluation/data-analysis tool, not operational source store | Test large Parquet scans, offline install and memory; no replacement without evidence |
| Apache Arrow / Parquet | Columnar interchange and immutable analytical snapshots | Current docs expose multi-file datasets and projection/predicate pushdown | Apache-2.0 | Use for export/benchmarks if useful; not primary transactional store | Validate schema evolution, partitioning, roundtrip and disk/scan metrics |
| OpenTelemetry Python | Stage-level traces and metrics | Traces/metrics documented stable; Python >=3.10 | Apache-2.0 | Optional runtime instrumentation after metric contract | Local console/file exporter test; no external telemetry required |
| MCP Python SDK 2.4.1 | Future MCP client/server surface | Currently pinned optional extra; CI in-process SDK job passes on Python 3.15 | MIT; verify transitive notices | Keep optional; no server execution currently | Verify current protocol compatibility, schemas, auth, cancellation, audit and sandbox boundary |
| OCI/Docker | Reproducible runtime isolation | Existing Docker build and no-network CLI smoke test pass | Engine/distribution terms | Keep; harden runtime profile | Non-root/rootless where possible, read-only root, cap-drop, no-new-privileges, seccomp, network off, CPU/RAM/PID/time limits |
| SPDX/CycloneDX SBOM + artifact attestations | Supply-chain traceability | Standardized formats/tooling available | Tool-specific | Required before approved MCP packages or production profile | Generate, validate, sign/attest and compare against allowlist |

## Version and platform findings

- Core Python 3.12–3.15 CI is green on PR #10.
- The optional FAISS extra is deliberately marked for Python <3.15; PyPI's 1.16.1 metadata also states <3.15. Do not remove the marker merely because core Python 3.15 works.
- Sentence Transformers 6.3.0 metadata lists classifiers through 3.14; keep it out of 3.15 until the complete PyTorch/Transformers/native stack passes.
- Docker currently builds from `python:3.15-slim`; pin the image digest and build dependency graph for release reproducibility.
- Tantivy's recent PyPI metadata lists Python >=3.11 and MIT, but platform wheel availability and native build reproducibility still require local matrix tests.
- Lucene 10.6.1 is current as of this review; JVM footprint and integration complexity must be measured rather than assumed.

## Why no engine is selected

The E0 set is not frozen. Current FTS5 is a baseline implementation, not a proven winner. No Tantivy/Lucene migration, model addition, vector ANN selection, fusion-weight tuning or reranker adoption should happen before the agreed evaluation and data-integrity gates. The existing adapters are retained as research foundations, not accepted product behavior.

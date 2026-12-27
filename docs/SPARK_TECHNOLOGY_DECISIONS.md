# SPARK — Technology Decisions and Reuse Register (v3)

**Review date:** 2026-12-26  
**Reviewed code:** main `7e101ea926ee62bd2b7938953a998dce861af336`  
**Status:** keep / candidate / conditional / defer. Discovery does not equal adoption. No dependency change is made by this audit.

## 1. Decision principles

1. Preserve mature components already in SPARK unless measured evidence shows a deficiency.
2. Separate core runtime from optional semantic/vector/MCP profiles.
3. Select by frozen E0 relevance, E1 scale, offline compatibility, license, platform wheels, security and operational cost.
4. Pin complete dependency graphs and model artifacts for supported profiles.
5. Do not add a distributed service, GPU requirement or second database before measurement.

## 2. Technology decisions

| Technology | Role and value | Maturity / compatibility snapshot | License / access | SPARK decision | Integration and acceptance |
|---|---|---|---|---|---|
| Python 3.12–3.15 | Core integration/runtime | Current CI matrix runs all four minors | PSF | KEEP | Maintain core matrix; optional extras have narrower support |
| ElementTree + gzip | Streaming PubMed XML | Standard library; already used; bounded decompression exists | Python | KEEP as baseline | Add source event accounting, DTD strategy and malformed-input tests |
| lxml 6.2.1+ | Optional XML/DTD validation | Mature parser; do not adopt merely for speed; prior XXE advisory fixed in 6.1.0 | BSD-style; verify wheel/license | CONDITIONAL | Compare DTD validation, memory and security with hardened ElementTree; disable entity resolution |
| SQLite + FTS5 | Embedded canonical store + lexical baseline | Already integrated; zero extra runtime service | SQLite terms | KEEP | Migrations, WAL policy, full corpus and integrity benchmarks |
| Tantivy Python 0.27.0 | Alternative lexical engine | PyPI release 2026-10-22; Python >=3.11; Rust-backed native wheels/source build | MIT | BENCHMARK ONLY | Validate wheels on all target OS/Python versions; analyzer parity, update/delete, quality and resources |
| Apache Lucene 10.6.1 | Alternative mature lexical/vector engine | Official release 2026-12-08; Java library | Apache-2.0 | BENCHMARK ONLY | JDK packaging, analyzer parity, update/delete and offline footprint |
| Sentence Transformers 6.3.0 | Embedding/Cross-Encoder APIs | Pinned in optional extras; upstream recommends Python 3.10+; PyTorch 2.2+ and Transformers 5+; upstream classifiers do not establish full Python 3.15 native-stack compatibility | Apache-2.0 | KEEP OPTIONAL; add semantic CI | Pin transitive graph and model/tokenizer hashes; local-only loading; test each supported platform |
| MedCPT query/article encoders | Biomedical dense retrieval | Biomedical-specific dual-encoder design | Model-card terms; verify each artifact/revision | PREFERRED CANDIDATE, NOT ADOPTED | E0 Recall@100/MRR/nDCG gain, exact model revision/hash, CPU/RAM and offline load |
| MedCPT Cross-Encoder | Biomedical reranking | Separate second-stage model architecture | Model-card terms; verify artifact | PREFERRED RERANK CANDIDATE, NOT ADOPTED | Bounded candidates; gain vs latency/RAM; local-only and hash checks |
| FAISS CPU 1.16.1 | Exact/ANN vector search | PyPI release 2026-12-04; published wheel classifiers through Python 3.14; no Python 3.15 classifier/wheel evidenced in reviewed release | MIT; inspect bundled notices | KEEP EXACT REFERENCE; exclude 3.15 extra until verified | Exact recall, index/ID generation, wheel hashes and platform matrix |
| HNSW / IVF / PQ | Approximate vector index families | Established trade-offs; not a single package decision | Implementation-specific | DEFER | Compare against FAISS Flat exact ground truth; recall/latency/RAM/build/update |
| RRF | Rank-list fusion | Deterministic, low-cost algorithm; helper exists | Algorithm | KEEP | Use typed channels; freeze k/weights; log contributions; tune only on development data |
| ir-measures 0.4.3 | Independent IR metric cross-check | Existing optional evaluation extra | Package license to recheck at lock time | KEEP AS EVAL EXTRA | Hand-computed fixtures and parity against SPARK metric implementation |
| TREC qrels/runfile conventions | Standard evaluation interchange | Harness and tests exist | Format/convention | KEEP | Frozen qrels, query set, runfile, manifest and exact denominator definitions |
| DuckDB 2.0.1 | Analytical SQL over local columnar data | Python >=3.11; suitable for local scans | MIT | OPTIONAL ANALYTICS ONLY | Evaluate on Parquet exports; not operational transaction store |
| Apache Arrow / Parquet | Columnar interchange and corpus analytics | Mature ecosystem | Apache-2.0 | OPTIONAL EXPORT/ANALYTICS | Schema evolution, roundtrip, scan throughput and disk |
| Official MeSH XML/RDF | Biomedical terminology and graph | Descriptor/qualifier annual; SCR/RDF daily Monday–Friday | NLM terms and reuse conditions | REQUIRED SOURCE | Match DTD/release; descriptors, qualifiers, SCR, deltas, rollback |
| MCP Python SDK v2.4.1 | Optional protocol client/server foundation | Current v2 docs require Python 3.11+; v2 has breaking changes from v1 | MIT; inspect transitive graph | KEEP OPTIONAL; FIX TEST | Test with v2 `Client(MCPServer)`; no execution from registry discovery |
| Docker / OCI | Reproducible isolation | Existing multi-stage image and hardened Compose profile | Engine/image-specific terms | KEEP | Digest-pinned base, no-network full workload, rootless and seccomp profiles |
| OpenTelemetry Python | Metrics/traces API | Stable ecosystem; MCP SDK includes API integration | Apache-2.0 | LATER OPTIONAL | Define local stage metrics first; exporter must not require network |
| SPDX / CycloneDX SBOM | Dependency transparency | Mature standards/tooling | Standard/tool license | REQUIRED BEFORE RELEASE | Generate, validate and attach to locked build artifacts |

## 3. Python and platform compatibility

| Profile | Current evidence | Decision |
|---|---|---|
| Core | CI runs 3.12, 3.13, 3.14, 3.15 | Keep declared core support |
| FAISS | 1.16.1 release metadata reviewed through Python 3.14; no 3.15 support evidence | Keep `python_version < '3.15'`; do not widen by assumption |
| Sentence Transformers | Package is pure Python, but PyTorch/Transformers/native dependencies determine real compatibility | Keep extra below 3.15 until full resolved stack passes; add semantic CI |
| MCP SDK 2.4.1 | Official v2 documentation says Python 3.11+ | Python 3.15 is plausible; current SPARK test is skipped and must be fixed |
| Tantivy 0.27.0 | Python >=3.11, Rust binding; wheel availability varies by platform | Test wheel or reproducible offline source build on every supported target |
| Docker | `python:3.15-slim` mutable tag | Pin digest and verify image SBOM/provenance |

## 4. Reuse posture

- Keep SQLite/FTS5 as the reference lexical implementation; benchmark Tantivy and Lucene only after E0 and E1.
- Keep ElementTree/gzip unless DTD or parsing evidence requires lxml; do not replace the parser for fashion.
- Keep FAISS Flat as exact vector reference; ANN only after measured scale pressure.
- Use Sentence Transformers as the model adapter, but stage MedCPT artifacts locally and record model/tokenizer hashes.
- Use official NLM PubMed and MeSH data as source-of-truth; build lifecycle and validation around them rather than recreating their vocabularies.
- Use ir-measures as an independent check, not as the only scoring authority.
- Use Arrow/Parquet and DuckDB for offline analytics/benchmark processing, not as a premature replacement for the operational store.
- Use the official MCP SDK only for reviewed protocol operations; discovery remains metadata-only until threat model and sandbox are accepted.

## 5. External source register

- PubMed baseline and update rules: https://pubmed.ncbi.nlm.nih.gov/download/
- MeSH XML/RDF release cadence: https://www.nlm.nih.gov/databases/download/mesh.html
- FAISS 1.16.1 package metadata and wheel classifiers: https://pypi.org/project/faiss-cpu/1.16.1/
- Sentence Transformers installation and API: https://pypi.org/project/sentence-transformers/
- Tantivy 0.27.0 metadata: https://pypi.org/project/tantivy/0.27.0/
- Lucene 10.6.1 release: https://lucene.apache.org/core/corenews.html
- MCP Python SDK v2 install/testing: https://py.sdk.modelcontextprotocol.io/get-started/installation/ and https://py.sdk.modelcontextprotocol.io/get-started/testing/
- Docker rootless: https://docs.docker.com/engine/security/rootless/
- Docker seccomp: https://docs.docker.com/engine/security/seccomp

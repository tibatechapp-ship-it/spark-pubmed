# SPARK Python Implementation

## Package identity

- Distribution: `spark-retrieval`
- Import namespace: `spark`
- CLI: `spark`
- Core Python: `>=3.12`; CI matrix: 3.12, 3.13, 3.14, 3.15
- Minimal core dependencies: Python standard library only.

## Implemented Python components

| Module | Responsibility | Current status |
|---|---|---|
| `spark.ingest` | Streaming PubMed XML and gzip ingestion | Implemented; releases one record at a time and rejects empty input |
| `spark.ingest` | SQLite document store and FTS5 index | Implemented; requires SQLite build with FTS5 |
| `spark.retrieval` | Lexical search through FTS5 BM25 ranking | Implemented baseline; not selected as full-corpus winner |
| `spark.retrieval` | Weighted Reciprocal Rank Fusion | Implemented pure Python helper |
| `spark.provenance` | SHA-256 file hashing and exact abstract quote offsets | Implemented; does not establish scientific claim support |
| `spark.mesh` | Staged MeSH XML ingestion and exact-term synonym expansion | Implemented; not a clinical ontology reasoner |
| `spark.semantic` | Local-only Sentence Transformers embedding adapter | Implemented adapter; requires staged model and optional dependencies |
| `spark.vector_index` | Exact cosine search through FAISS CPU bindings | Implemented adapter; requires optional dependencies |
| `spark.rerank` | Bounded local-only Cross-Encoder reranking | Implemented adapter; requires staged model and optional dependencies |
| `spark.mcp_registry` | Official registry metadata search | Implemented metadata-only; never installs or executes a server |
| `spark.cli` | Ingest, search, MeSH, MCP metadata and evidence commands | Implemented |

## Optional dependency groups

- `.[mcp]`: pinned MCP Python SDK/CLI.
- `.[semantic]`: Sentence Transformers 6.3.0.
- `.[vector]`: FAISS CPU 1.16.1.
- `.[retrieval]`: semantic and vector dependencies together.

The current published package classifiers for the semantic and FAISS dependencies list Python through 3.14, not 3.15. Their extras therefore use a Python-version marker and are not installed on 3.15. The SPARK standard-library core remains tested on 3.15. Do not interpret core compatibility as proof that optional native/ML wheels support the same interpreter.

## Reusing external capabilities through Python

SPARK integrates mature implementations through Python APIs or bindings; it does not reimplement their underlying engines.

- Dense retrieval: load a locally staged, pinned biomedical model with network access disabled.
- Vector indexing: use Python bindings for exact/approximate indexes; record recall, memory and index-build costs.
- Reranking: apply a locally staged Cross-Encoder only to a bounded candidate pool.
- Biomedical terminology: parse staged MeSH XML through a Python adapter; expansion is explicit and opt-in.
- MCP: search official registry metadata; source/license/digest/isolation review remains mandatory before acquisition or execution.
- Container operations: manage OCI/Docker assets through documented host CLI calls; container execution remains outside the Python process and network-isolated.

## Python-only policy

All SPARK-owned executable logic, CLI commands, tests, build orchestration helpers and integration adapters must be Python. YAML, TOML, JSON, XML and Dockerfile remain declarative configuration/data formats.

Third-party engines may internally use other implementation languages. Their use is permitted only as pinned, license-reviewed dependencies exposed to SPARK through Python interfaces. SPARK does not fork or rewrite those engines.

## Current limitations

- FTS5 is a reproducible lexical baseline, not a decision that it scales best.
- MeSH expansion currently matches exact preferred terms/synonyms; it does not implement broad query parsing or semantic inference.
- Semantic, vector and reranking adapters have not yet been benchmarked on a frozen SPARK corpus.
- Model files must be staged locally; adapter calls do not download models or enable remote custom code.
- MCP discovery returns untrusted metadata only; no server package is installed or executed.
- No corpus-scale quality, performance or offline-container claim is made until controlled corpus benchmarks pass.

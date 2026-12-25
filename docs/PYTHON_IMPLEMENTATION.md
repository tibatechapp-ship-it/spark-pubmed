# SPARK Python Implementation

## Package identity

- Distribution: `spark-retrieval`
- Import namespace: `spark`
- CLI: `spark`
- Python: `>=3.12`; CI matrix: 3.12, 3.13, 3.14, 3.15
- Core implementation uses Python modules and the Python standard library.

## Implemented Python components

| Module | Responsibility | Current status |
|---|---|---|
| `spark.ingest` | Streaming PubMed XML and gzip ingestion | Implemented; fixture tests added |
| `spark.ingest` | SQLite document store and FTS5 index | Implemented; requires SQLite build with FTS5 |
| `spark.retrieval` | Lexical search through FTS5 BM25 ranking | Implemented baseline; not selected as full-corpus winner |
| `spark.retrieval` | Weighted Reciprocal Rank Fusion | Implemented pure Python helper |
| `spark.provenance` | SHA-256 file hashing and exact abstract quote offsets | Implemented; does not establish scientific claim support |
| `spark.cli` | Ingest, search and evidence-verification commands | Implemented |

## Reusing external capabilities through Python

SPARK should integrate mature implementations through Python APIs or bindings where available. It should not reimplement their underlying engines.

- Lexical engines: use supported Python APIs/bindings and compare on the same frozen corpus.
- Dense retrieval: load pinned model artifacts through Python inference libraries; keep model packages optional.
- Vector indexing: use Python bindings for exact/approximate indexes; record recall, memory and index-build costs.
- Biomedical terminology: parse staged MeSH XML/RDF through Python ingestion adapters.
- MCP: use the Python SDK and Python transport adapters; registry discovery is metadata-only until an asset passes license, digest and isolation review.
- Container operations: manage OCI/Docker assets through pinned Python tooling or documented host CLI calls; container execution remains outside the Python process and network-isolated.

## Python-only policy

All SPARK-owned executable logic, CLI commands, tests, build orchestration helpers and integration adapters must be Python. YAML, TOML, JSON, XML and Dockerfile remain declarative configuration/data formats; they are not application-language alternatives.

Third-party engines may internally use other implementation languages. Their use is permitted only as pinned, license-reviewed dependencies exposed to SPARK through Python interfaces. SPARK does not fork or rewrite those engines.

## Current limitations

- The FTS5 implementation is a reproducible lexical baseline, not a decision that FTS5 scales best.
- The current evidence helper verifies exact text presence and offsets only.
- No dense model, vector engine, reranker, MeSH expansion or external MCP server is enabled by default.
- No corpus-scale quality, performance or offline-container claim is made until CI and controlled corpus benchmarks pass.

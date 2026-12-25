# SPARK — Scientific Literature Retrieval

SPARK is a reproducible research-software project for locating scientific literature and preserving traceable links between a research question, retrieved records, and source evidence.

The first deliverable is reliable PubMed record ingestion, lexical retrieval, and source provenance. Semantic retrieval, MeSH expansion, reranking, vector indexing and MCP discovery are optional, explicit Python adapters.

> Current status: Python core and optional adapter implementations. No frozen retrieval benchmark, production-readiness, or scientific-validity claim is made.

## Current capabilities

- Streaming PubMed XML and gzip ingestion into SQLite/FTS5.
- BM25 lexical retrieval and weighted Reciprocal Rank Fusion.
- SHA-256 source integrity helpers and exact abstract quote offsets.
- Staged MeSH XML ingestion and exact-term synonym expansion.
- Local-only Sentence Transformers embedding and Cross-Encoder reranking adapters.
- Exact cosine vector search through optional FAISS CPU bindings.
- Metadata-only search of the official MCP registry; no server is installed or executed.

## Principles

1. Measure before optimizing.
2. Separate retrieval from evidence validity.
3. Preserve stable identifiers and source provenance.
4. Make malformed, incomplete, ambiguous and empty inputs visible.
5. Reproduce runs from source identity, checksums, configuration and software revision.
6. Do not commit bulk biomedical datasets, credentials, private data, indexes or benchmark outputs without approval.

## Development

The distribution is `spark-retrieval`, import namespace `spark`, and CLI `spark`. Core Python support is 3.12–3.15. Install the minimal package with:

```bash
python -m pip install -e .
```

Optional extras:

```bash
python -m pip install -e '.[mcp]'
python -m pip install -e '.[semantic]'
python -m pip install -e '.[vector]'
python -m pip install -e '.[retrieval]'
```

The current optional semantic/vector wheel declarations support Python through 3.14; their extras are marked not to install on Python 3.15. Core CI still tests Python 3.15.

### Core commands

```bash
spark ingest path/to/pubmed.xml.gz --db out/spark.db
spark mesh-ingest path/to/desc2027.xml --db out/spark.db
spark search "heart failure" --db out/spark.db --limit 100
spark search "Heart Diseases" --db out/spark.db --mesh-expand
spark verify-evidence 123 --quote "exact source text" --db out/spark.db
spark mcp-search "biomedical"
```

MeSH input must be staged from an official release and matched to its production-year DTD. MCP search is metadata-only and does not grant permission to acquire or execute a server.

### Local model adapters

Stage model files before use. Model loading disables network access and remote custom code. Use the semantic, vector and reranking adapters only after recording model revision, license, artifact hash, hardware and resource limits.

### Docker

Build with `docker build -t spark-retrieval:local .`. The runtime is designed for offline operation, read-only root, non-root execution, dropped Linux capabilities and no network. Stage corpus data under `./data` and outputs under `./out`.

## Evaluation

E0 defines independent query authoring, dual relevance judgments, adjudication, pooled candidate evaluation and metric denominator rules. The templates are not a populated benchmark; E0 remains unfrozen until its acceptance checklist is complete.

## Safety and limitations

SPARK is a research and information-retrieval tool, not a medical device or substitute for professional judgment. Retrieval rank, textual overlap and citation provenance are not proof of clinical or scientific validity.

## Data and source attribution

PubMed and MeSH data are provided by the U.S. National Library of Medicine. Follow the applicable data-use and article-level license terms. SPARK is independent and is not an NLM product or endorsement.

## License

The project license is intentionally pending project-owner selection. No redistribution rights should be inferred from this repository until a license is added.

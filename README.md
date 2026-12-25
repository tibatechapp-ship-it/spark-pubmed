# SPARK — Scientific Literature Retrieval

SPARK is a reproducible research-software project for locating scientific literature and preserving traceable links between a research question, retrieved records, and source evidence.

The long-term direction is a literature-understanding and evidence-comparison platform. The first deliverable is deliberately narrower: **reliable retrieval of a requested PubMed record and verification of its provenance**.

> Current status: Python core implementation. No retrieval benchmark, production readiness, or scientific-validity claim is made by this README.

## Current scope

### In scope for the first milestone
- Import and parse a defined PubMed baseline input.
- Normalize bibliographic metadata while preserving source identifiers.
- Retrieve candidate records for a query.
- Evaluate retrieval against a separately prepared, frozen question set.
- Preserve record-level provenance so results can be traced back to source records.
- Report failures and limitations rather than silently returning unsupported results.

### Explicitly out of scope for the first milestone
- Clinical recommendations or diagnosis.
- Claims that a retrieved passage scientifically supports an answer.
- Full-text PMC ingestion and evidence-conflict analysis.
- Embeddings, learned rerankers, or advanced semantic retrieval before a measured baseline.
- Automated scientific conclusions.

## Principles

1. **Measure before optimizing.** Establish a reproducible baseline before selecting an index engine or adding semantic models.
2. **Separate retrieval from evidence validity.** Finding a record or matching a passage does not prove that it supports a scientific claim.
3. **Preserve provenance.** Keep stable identifiers and source metadata with every indexed record and evaluation result.
4. **Make failures visible.** Empty, malformed, incomplete, or ambiguous records must not become silent successes.
5. **Reproducibility first.** Record input identity, checksums, configuration, software version, and evaluation methodology.
6. **Minimize data in Git.** Do not commit bulk PubMed/PMC datasets, credentials, private data, generated indexes, or benchmark outputs unless explicitly approved.

## Planned stages

Stages are ordered by evidence gates, not calendar dates.

- **Foundation:** repository rules, package layout, tests, and CI.
- **E0 — independent evaluation:** freeze a question set and relevance judgments; define metrics and evaluation protocol before tuning retrieval.
- **E1 — reproducible PubMed baseline:** ingest a documented baseline file and measure indexing and retrieval costs.
- **E2 — retrieval engine decision:** compare candidate engines on the same corpus and evaluation set; choose only from measured results.
- **E3 — retrieval quality:** analyze failure classes and improve lexical retrieval with controlled experiments.
- **Later research:** MeSH, semantic retrieval, PMC full text, and evidence-conflict analysis only after earlier gates are passed.

## Evaluation expectations

The initial evaluation protocol should report at least:
- MRR@10 and Recall@100, with denominator and relevance-judgment coverage stated.
- Query-level results, including failures and unjudged cases.
- Indexing time, peak memory, and index size where measurable.
- Worst-case query latency as well as aggregate latency.
- Exact corpus identity and checksum, configuration, and software revision.

Metrics must not be presented without their evaluation-set definition. A result on a small sample must not be generalized to the full PubMed collection.

## Technical asset inventory

The technology-only inventory, machine-readable catalog, source references, reuse dispositions, and verification gates are maintained in [docs/TECHNICAL_ASSETS.md](docs/TECHNICAL_ASSETS.md). The inventory does not select an engine or authorize dependency adoption.

## Repository map

The initial repository foundation is being introduced through a reviewed pull request. The Python package is `spark`. Streaming ingestion, local lexical retrieval, rank fusion, and evidence-span verification are implemented as an initial runnable core. Dense retrieval, model inference, and full claim-support validation remain separate research gates.

## Development

Use Python 3.15 as the development default; CI checks Python 3.12–3.15. The distribution is `spark-retrieval` and the import namespace is `spark`. Install with `python -m pip install -e .`. Optional MCP client/server tooling is installed with `python -m pip install -e '.[mcp]'`; it is excluded from the minimal runtime by default.

### Python core commands

```bash
python -m spark.cli --help
spark ingest path/to/pubmed.xml.gz --db out/spark.db
spark search "heart failure" --db out/spark.db --limit 100
spark verify-evidence 123 --quote "exact source text" --db out/spark.db
```

### Docker

Build with `docker build -t spark-retrieval:local .`. Run the isolated offline service with `docker compose up --build`. The runtime has no network, a read-only root filesystem, no Linux capabilities and a non-root user. Stage corpus data under `./data` and outputs under `./out`.

### MCP integration

Registry discovery retrieves metadata only; it does not approve or execute a server. Review [MCP acquisition and security controls](docs/MCP_INTEGRATION_AND_ACQUISITION.md) before adding any connector.

## Data and source attribution

PubMed records are provided by the U.S. National Library of Medicine (NLM). Follow the applicable NLM data-use guidance and source terms. SPARK is an independent project and is not an NLM product or endorsement.

## Safety and limitations

SPARK is a research and information-retrieval tool, not a medical device or substitute for professional judgment. Retrieval rank, textual overlap, and citation provenance are not proof of clinical or scientific validity.

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md) once the repository foundation PR is available. Report suspected vulnerabilities privately rather than publishing exploit details in an issue.

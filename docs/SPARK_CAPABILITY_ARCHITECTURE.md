# SPARK — Capability Architecture

**Product identity:** SPARK Scientific Retrieval & Evidence Engine  
**Architecture revision:** 1.0  
**Implementation language:** Python for all SPARK-owned executable logic.

SPARK is organized around capabilities, not imported project identities. Each capability exposes a stable Python boundary; mature external engines remain replaceable implementation dependencies behind that boundary.

## Capability map

| SPARK name | Responsibility | Python boundary | Delivery state |
|---|---|---|---|
| **SPARK Core** | Configuration, shared contracts, runtime identity | `spark` | Implemented foundation |
| **SPARK Intake** | Stream biomedical source records and release metadata | `spark.ingest` | PubMed XML/GZIP path implemented |
| **SPARK Normalize** | Canonical identifiers, metadata and text normalization | ingestion contracts | Partial; expand only against source fixtures |
| **SPARK Index** | Durable document store and lexical index | SQLite / FTS5 adapter | Implemented baseline |
| **SPARK Recall** | Candidate retrieval from lexical and semantic channels | `spark.retrieval`, `spark.semantic` | Lexical implemented; semantic adapter available |
| **SPARK Concepts** | Medical vocabulary ingestion and controlled query expansion | `spark.mesh` | Staged MeSH path implemented; release-scale validation pending |
| **SPARK Vector** | Dense-vector persistence and nearest-neighbor retrieval | `spark.vector_index` | Optional FAISS adapter |
| **SPARK Fusion** | Merge ranked candidate lists with inspectable per-channel contributions | `spark.retrieval` | Weighted RRF and explainable trace implemented |
| **SPARK Rerank** | Bounded candidate re-scoring | `spark.rerank` | Optional Cross-Encoder adapter |
| **SPARK Evidence** | Record identity, source integrity and exact evidence offsets | `spark.provenance` | Implemented baseline; claim support is not inferred |
| **SPARK Capsule** | Content-addressed experiment manifest and tamper verification | `spark.run_capsule` | Implemented; CI verification pending |
| **SPARK Bridge** | Discover and later connect approved MCP capabilities | `spark.mcp_registry` | Metadata discovery only; no acquisition or execution |
| **SPARK Evaluate** | Independent relevance and resource measurement | E0 protocol and evaluation tooling | Protocol drafted; benchmark not frozen |
| **SPARK Runtime** | Reproducible, offline and constrained execution | Python CLI + OCI runtime | Container smoke tests pass; full workload proof pending |

## Architectural rules

1. **Python is the integration language.** All SPARK-owned commands, adapters, orchestration, validation and tests are Python. TOML, YAML, JSON, XML and Dockerfiles remain declarative formats.
2. **Reuse behind boundaries.** Do not rewrite mature retrieval, vector, parsing or model implementations. Wrap them with narrow Python interfaces and pin exact versions.
3. **No dependency becomes mandatory by branding.** Optional capabilities remain optional until compatibility, license, offline behavior, resource use and measurable value are proven.
4. **Source truth is immutable.** Preserve original release identity, source identifiers and checksums separately from normalized records and derived indexes.
5. **Evidence is not inference.** A valid PMID, matching quote and checksum do not prove that a passage supports a scientific claim.
6. **MCP discovery is not permission.** Registry metadata is untrusted. Acquisition and execution require separate license, artifact, dependency and sandbox gates.
7. **Benchmark before selection.** No lexical engine, dense model, fusion weights or reranker is declared the winner without frozen E0 results.
8. **No silent degradation.** Empty imports, missing model files, incompatible schemas, failed integrity checks and unavailable optional extras must be explicit.

## Naming and presentation policy

- Public product headings use SPARK capability names.
- Python import paths remain concise, lowercase and stable.
- Third-party technology names appear only where needed for dependency, attribution, compatibility or license transparency.
- Original biomedical article titles and source metadata are never rewritten; branding applies to SPARK-owned interfaces and documentation.
- Imported code is not renamed in a way that obscures its original copyright or license notices.

## Release gates

| Gate | Evidence required |
|---|---|
| Intake integrity | Official release checksum, nonzero records, counts, malformed-record report |
| Index scale | Build time, peak RAM, disk footprint, update/restart correctness |
| Retrieval quality | Frozen queries and qrels; MRR@10, Recall@100, nDCG@10 |
| Semantic value | Same corpus and query set; measured gain versus lexical baseline |
| Evidence integrity | Exact source span, offsets, PMID mapping and tamper detection |
| MCP safety | Metadata-only default, reviewed immutable artifacts, sandbox adversarial tests |
| Offline runtime | Full container workflow with network disabled and resource limits |
| Reproducibility | Pinned dependencies, model/data hashes, verified Run Capsule and repeatable outputs |

This architecture names the product experience. It does not upgrade an adapter or a drafted gate into a completed capability.

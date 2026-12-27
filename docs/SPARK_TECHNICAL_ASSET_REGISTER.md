# SPARK Technical Asset Register

**Snapshot date:** 2026-12-25  
**Scope:** reusable technical capabilities, libraries, models, data resources, evaluation assets, packaging and operational methods.  
**Naming policy:** this register identifies technologies and implementations only. It does not name competing products or external solution projects.  
**Decision status:** inventory and due-diligence record only. It is not an implementation plan and does not authorize dependency adoption.

## 1. Executive status

This register consolidates the technical assets identified across public source-code hosting, model and dataset hubs, container registries, official biomedical data portals, standards documentation, and research/evaluation resources.

| Area | Inventory status | Reuse posture |
|---|---|---|
| Biomedical source data | Documented and source-verified | Use official distribution and preserve release identity |
| XML/document processing | Candidate implementations identified | Reuse mature parsers; retain SPARK validation |
| Lexical retrieval | Multiple mature engine families identified | Benchmark behind one adapter |
| Dense retrieval and reranking | Model families and vector methods identified | Optional, gated by offline and resource tests |
| Medical terminology | MeSH and licensed terminology sources identified | MeSH-first; additional vocabularies require license review |
| Hybrid ranking | Standard fusion and reranking methods identified | Compare experimentally |
| Provenance/evidence | Required patterns identified | Implement SPARK-owned auditable layer |
| Evaluation | Metrics and external datasets identified | External data is supplementary; E0 remains independent |
| Storage/performance | Suitable formats and methods identified | Keep source data separate from derived indexes |
| Offline packaging/security | Container and supply-chain controls identified | No-egress proof is mandatory before acceptance |

**Important limitation:** public web and repository metadata can establish that an asset exists and document its declared capabilities. They cannot establish that it builds, runs offline, scales, or improves SPARK retrieval without executing it in a controlled environment. No such runtime or performance claim is made in this register.

## 2. SPARK capability taxonomy

The inventory is organized into SPARK-specific capability groups. These names are internal labels, not claims that the functionality has already been implemented.

| SPARK capability | Technical scope | Candidate assets |
|---|---|---|
| **SPARK Ingest** | Baseline/update ingestion, checksums, resumability | PubMed XML, gzip, streaming parser, incremental change application |
| **SPARK Parse** | Structured biomedical record extraction | lxml, Python XML parsers, Biopython Entrez parsers |
| **SPARK Normalize** | Canonical identifiers, text and metadata | Unicode normalization, DOI normalization, PMID/PMCID mapping, language detection |
| **SPARK Lexical** | Exact and term-based retrieval | BM25, inverted indexes, field weighting, phrase/Boolean/fuzzy search |
| **SPARK Semantic** | Meaning-based candidate retrieval | MedCPT encoders, biomedical transformer encoders, sentence embeddings |
| **SPARK Vector** | Dense vector persistence and nearest-neighbor search | FAISS Flat, HNSW, IVF, PQ, memory mapping |
| **SPARK Fusion** | Candidate merge and ranking | RRF, weighted RRF, score normalization, candidate pooling, deduplication |
| **SPARK Rerank** | Expensive relevance scoring on a bounded pool | Cross-Encoder, pairwise ranking, learning-to-rank |
| **SPARK MeSH** | Medical concept normalization and expansion | MeSH XML/RDF, descriptors, qualifiers, SCRs, tree hierarchy |
| **SPARK Evidence** | Source, passage, and citation traceability | PMID/DOI mapping, evidence spans, offsets, SHA-256, provenance graph |
| **SPARK Evaluate** | Independent relevance and operational evaluation | MRR@10, Recall@100, nDCG@10, P/R, MAP, latency, RAM, index size |
| **SPARK Store** | Durable source and derived-data storage | SQLite, FTS5, PostgreSQL, DuckDB, Parquet, JSONL, Arrow, NumPy |
| **SPARK Runtime** | Reproducible offline execution | Docker, pinned dependencies, local model loading, SBOM, resource limits |

## 3. Biomedical data assets

### 3.1 PubMed record distribution

| Asset | Purpose | Important operational rule | Status |
|---|---|---|---|
| Annual baseline XML | Full snapshot of citation records | Load the complete baseline before updates | Source-verified |
| Daily update XML | New, revised, and deleted citations | Apply in numerical order; revisions replace old records and deletions remove records | Source-verified |
| PubMed DTD | XML structure validation | Pin the DTD version associated with the corpus release | Source-verified |
| MD5 release files | Download integrity check | Verify every downloaded archive against its supplied checksum | Source-verified |
| E-utilities | Search, link, and retrieval API | Treat as an acquisition interface, not an offline runtime dependency | Source-verified |
| Entrez Direct | Command-line access to Entrez | Stage binaries and data before offline execution if used | Identified |

**SPARK rule:** retain original archive name, release identifier, download timestamp, byte size, checksum algorithm/value, parser version, record counts, and import outcome. Do not silently accept a zero-record import.

### 3.2 PMC full text and identifier crosswalks

| Asset | Purpose | Restriction / caveat | Status |
|---|---|---|---|
| PMC JATS XML | Full-text article structure | Reuse depends on each article's rights/license | Source-verified |
| PMC OAI-PMH | Harvest metadata and permitted full text | Respect allowed reuse sets and service rules | Source-verified |
| BioC XML/JSON | Machine-readable full text | Restrict to supported/authorized collections | Source-verified |
| PMC ID Converter | PMID/PMCID/DOI crosswalk | Use for identifier resolution, not as offline dependency | Source-verified |
| Open-access license metadata | Rights-aware full-text selection | Preserve license and source evidence per article | Source-verified |

**Critical update:** legacy PMC article-dataset distribution paths were announced for retirement in 2026. New ingestion must follow current PMC distribution documentation, not old FTP or cloud path examples.

### 3.3 Medical terminology

| Asset | Function | Licensing/access |
|---|---|---|
| MeSH XML | Descriptors, qualifiers, supplementary concept records | Official annual XML; pair with matching DTD |
| MeSH RDF | Linked data, identifiers, labels, relationships, query interface | Official RDF downloads and services |
| UMLS Metathesaurus | Cross-vocabulary concepts and synonyms | Individual license/UTS account; inspect source-vocabulary restrictions |
| UMLS Semantic Network | Semantic types and relations | Same release/license review |
| SPECIALIST Lexicon and lexical tools | Lexical variants and normalization | Same release/license review |

MeSH should be the first terminology asset evaluated because it is directly aligned with biomedical indexing. UMLS is not a frictionless public-domain dependency: access is licensed and individual vocabulary terms may carry additional conditions.

## 4. Parsing, normalization and data quality assets

| Capability | Candidate technologies/methods | SPARK acceptance checks |
|---|---|---|
| Streaming XML | lxml iterparse; Python ElementTree iterparse; SAX | Bounded memory; correct compressed-stream handling |
| Compressed input | gzip | Validate archive and detect truncation |
| Entrez parsing | Biopython Bio.Entrez / Bio.Medline | Compare parsed identifiers and counts with source |
| Canonical identifiers | PMID, PMCID, DOI | Preserve raw and normalized values; never merge conflicting IDs silently |
| Text normalization | Unicode NFC/NFKC, whitespace normalization | Preserve original source text and reversible offsets where required |
| Tokenization | Biomedical tokenization, punctuation-aware tokenization | Test hyphens, Greek letters, gene/protein names, dosage strings |
| Deduplication | Identifier-first, checksum/content similarity second | Keep deterministic survivor policy and duplicate audit trail |
| Validation | DTD/schema checks, required-field rules, type checks | Quarantine invalid records; never silently drop them |
| Incremental updates | Change log, upsert/delete, checkpoints | Idempotent replay and crash recovery |
| Data versioning | Immutable release manifest | Reproduce corpus exactly from manifest |

## 5. Lexical retrieval assets

### 5.1 Retrieval methods

- BM25 with configurable k1/b and documented IDF behavior.
- TF-IDF as a simple diagnostic baseline.
- Inverted index with postings lists.
- Multi-field indexing and field boosts (title, abstract, MeSH, publication type).
- Phrase and proximity queries.
- Boolean operators and field filters.
- Prefix, wildcard and fuzzy matching with explicit cost limits.
- N-gram indexing for spelling/substring recovery.
- Synonym and acronym expansion.
- Query parsing and query classification.
- Date, language, publication type and other metadata filters.

### 5.2 Engine families to benchmark

| Engine/implementation | Role | Known trade-offs to test | License / distribution note |
|---|---|---|---|
| Apache Lucene | Mature inverted index and BM25 | JVM packaging, index size, build/query throughput | Apache-2.0 |
| Tantivy | Rust-based full-text indexing/search | Python binding maturity, feature parity, memory and update behavior | MIT; verify exact release/dependencies |
| SQLite FTS5 | Embedded full-text search | Tokenizer behavior, BM25 scoring, scale and concurrent access | SQLite project terms; verify build enables FTS5 |
| Pyserini/Anserini | Reproducible Lucene-backed IR workflows | Java/runtime footprint and dependency breadth | Apache-2.0; inspect transitive licenses |
| Elasticsearch-compatible engine | Distributed full-text search | Service overhead, memory, deployment and offline image size | Verify selected distribution/version license before use |
| rank_bm25-style in-process implementation | Small test/reference baseline | Corpus-wide IDF behavior, memory and scale | Inspect exact package license and IDF formula |

**Do not compare scores from different engines without controlling analyzers, fields, filters, candidate depth, query text, and judged corpus.** A two-document BM25 fixture is a parser/contract test, not a meaningful ranking benchmark.

## 6. Semantic retrieval and model assets

| Asset family | Intended use | Required evidence before adoption |
|---|---|---|
| MedCPT Query Encoder | Encode biomedical questions | Exact model revision, tokenizer files, hash, CPU/GPU RAM, offline load |
| MedCPT Article Encoder | Encode titles/abstracts | Exact model revision, corpus encoding throughput, vector dimensions, index size |
| MedCPT Cross-Encoder | Rerank a bounded candidate set | Candidate depth, per-query latency, peak memory, MRR gain |
| PubMedBERT | Biomedical language representation/backbone | Model card/license, revision, task suitability, resource cost |
| BioBERT | Biomedical text representation/NER backbone | Model card/license, task suitability, tokenizer compatibility |
| General sentence-transformer encoders | Embedding baseline/alternative | Domain mismatch risk, license, offline packaging |
| Biomedical NER models | Extract biomedical entities | Entity types, precision/recall, model license and local runtime |
| ONNX Runtime / quantized inference | Lower-footprint inference | Numerical parity, CPU latency and quality regression |

MedCPT's published architecture separates a bi-encoder retriever from a cross-encoder reranker. These are different stages and must be measured separately. The published model cards identify the released encoder assets as public domain; still pin immutable revisions and audit the exact downloaded files.

**Offline model contract**
1. Download model/tokenizer/config revisions during the build or staging phase.
2. Record immutable revision IDs and SHA-256 for every file.
3. Load with local-only mode and offline environment flags.
4. Test in a container with network disabled.
5. Record cold-start time, warm query latency, peak RAM/VRAM and disk footprint.
6. Fail closed if any asset is missing; never fall back to network download.

## 7. Vector indexing and storage

| Method | Strength | Cost / caveat |
|---|---|---|
| Flat exact search | Exact similarity baseline | Linear scan; high query cost at scale |
| HNSW | Fast approximate nearest-neighbor search | High memory overhead; deletion/update semantics need testing |
| IVF-Flat | Clustered candidate search | Requires training; recall depends on probes |
| IVF-PQ | Compressed approximate search | Quantization loss; training and tuning required |
| OPQ/PQ | Vector compression | Adds training/transform complexity |
| Scalar quantization | Compact vectors | Accuracy trade-off |
| Memory-mapped vectors | Avoid loading all vectors eagerly | I/O and random-access performance constraints |
| Sharded vector indexes | Parallel/distributed scale | Merge consistency and operational complexity |

FAISS documentation explicitly frames index choice as a speed/accuracy/memory trade-off. All vector storage estimates must include graph/codebook/ID/metadata overhead, not just raw vector bytes.

## 8. Hybrid ranking and reranking

| Method | Purpose | Evaluation note |
|---|---|---|
| Reciprocal Rank Fusion (RRF) | Fuse independent ranked lists | Tune rank constant on development set only |
| Weighted RRF | Give sources different influence | Weights must be frozen before final evaluation |
| Score normalization | Normalize incomparable scores | Validate calibration and avoid leakage |
| Candidate pooling | Union top-k candidates from retrievers | Record per-source candidate counts |
| Cross-Encoder reranking | Joint query-document scoring | Apply only to bounded candidate pool |
| Pairwise/listwise learning-to-rank | Learn ranking preferences | Requires leakage-safe training judgments |
| MMR/diversification | Reduce near-duplicate result dominance | Measure relevance loss and diversity gain |
| Duplicate suppression | Collapse duplicate records/versions | Preserve canonical and alternate identifiers |

Do not assume RRF or reranking improves performance. Each is a separate experiment against the same frozen query set.

## 9. Evidence and provenance assets

SPARK should own this layer rather than importing a complete answer-generation pipeline.

Required record lineage:
- Corpus release and source archive identity.
- Original record identifier and normalized PMID/PMCID/DOI.
- Original source record checksum and normalized-content checksum.
- Parser and normalization version.
- Index build ID and engine/configuration.
- Query ID and exact query text.
- Retrieval source, raw rank, raw score and fusion rank.
- Evidence text span, source field, character/token offsets.
- Citation mapping and verification outcome.
- Article license/rights metadata when full text is used.

Evidence validation levels:
1. **Identity:** the cited record exists in the selected corpus snapshot.
2. **Containment:** the quoted passage exists in the source text and offsets resolve.
3. **Support:** the passage actually supports the scientific claim. This requires a separate annotated task and must not be inferred from identity or containment.

Cryptographic controls:
- SHA-256 for immutable artifacts and manifests.
- Signed or otherwise protected release manifests.
- Deterministic serialization before hashing.
- Explicit hash algorithm and encoding.
- Tamper tests for index/model/configuration manifests.

## 10. Evaluation assets

### 10.1 Metrics

| Metric | Use | Important caveat |
|---|---|---|
| MRR@10 | First relevant record rank | Denominator is judged queries only; report judged count |
| Recall@100 | Relevant records retrieved in top 100 | Valid only relative to the judged pool |
| nDCG@10 | Graded ranking quality | Requires consistent graded judgments |
| Precision@10 | Relevant fraction in top 10 | State treatment of unjudged records |
| MAP | Average precision over queries | Requires explicit relevance policy |
| Hit@k | At least one relevant result | Complementary, not a ranking substitute |
| P50/P95/max latency | Operational response time | Separate cold/warm and indexing/query phases |
| Throughput | Queries per unit time | State concurrency and hardware |
| Index bytes/record | Storage efficiency | Include sidecars and metadata |
| Peak RSS/VRAM | Resource envelope | Measure process and container limits |
| Indexing throughput | Ingest/build cost | Report records/sec and total elapsed time |

### 10.2 External evaluation data

| Resource family | What it can contribute | What it cannot prove |
|---|---|---|
| BioASQ historical tasks | Biomedical questions, relevant articles, snippets, MeSH concepts, expert annotations | It is not the official SPARK query set; task formats/years differ |
| TREC Clinical Decision Support collections | Clinical information-retrieval topics and relevance judgments | Clinical case retrieval is not identical to general PubMed record discovery |
| Scientific claim-evidence datasets | Passage and claim-support annotations | Claim verification is not equivalent to finding a target study |
| Public biomedical IR datasets | External sanity checks and domain generalization | Cannot replace SPARK E0 or official held-out evaluation |
| SPARK E0 | Independent, blinded, task-specific evaluation | Must remain isolated from engine tuning until frozen |

Dataset licensing must be checked independently from code licensing. Some corpora combine claim annotations, abstracts and source text under different licenses. Do not redistribute data merely because a code repository is permissively licensed.

## 11. Storage and data interchange

| Asset | Appropriate role | Caveat |
|---|---|---|
| SQLite | Embedded metadata and state store | Write concurrency and file-level backup strategy |
| SQLite FTS5 | Embedded lexical index | Ensure runtime build supports FTS5 |
| PostgreSQL | Larger relational metadata / concurrent service | Server overhead; offline deployment complexity |
| DuckDB | Analytical scans and corpus profiling | Not automatically a transactional serving store |
| Parquet | Columnar immutable analytical snapshots | Schema evolution and row-group sizing |
| JSONL | Streaming interchange and predictions | Validate schema, UTF-8 and one-object-per-line |
| Apache Arrow | In-memory columnar interchange | Version compatibility |
| NumPy arrays | Dense vector storage | Shape/dtype/endianness metadata required |
| Memory-mapped arrays | Large vector access | Lifecycle and file integrity |
| Content-addressed storage | Immutable artifact deduplication | Hash collision policy and canonical bytes |

## 12. Runtime, packaging and supply-chain assets

- OCI/Docker images with multi-stage builds.
- Build-time dependency wheelhouse and no-index runtime installation.
- Pinned Python, Java, Rust, CUDA and native library versions as applicable.
- Offline model and tokenizer staging.
- Network-disabled build/runtime tests.
- CPU-only fallback path and explicit optional GPU path.
- Resource limits and deterministic thread settings.
- SBOM in SPDX or CycloneDX format.
- Image digest and build provenance.
- SHA-256 manifest for all model/data/index artifacts.
- Vulnerability and license scanning.
- Reproducible test fixtures and deterministic seeds.
- Structured logs and machine-readable run manifests.

A container that merely starts with network disabled is not proof of offline readiness. The complete test must exercise data loading, model loading, indexing, search, output serialization and evidence verification with egress blocked.

## 13. Platform coverage and findings

| Platform/source class | Assets covered | Evidence type | Remaining limitation |
|---|---|---|---|
| Public code hosting | Parser, retrieval, evaluation, provenance and deployment implementations | Repository metadata, source trees, manifests, tests and license files where accessible | A static audit is not an execution audit |
| Model hubs | Encoder/reranker model cards, weights, tokenizer/config assets | Model cards, declared licenses and file metadata | Weight download, hashes and runtime not yet verified |
| Dataset hubs | Biomedical IR and claim/evidence evaluation resources | Dataset cards and release documentation | Dataset-specific access and license terms need per-resource review |
| Container registries | Runtime images and base-image availability | Registry metadata and official container documentation | Exact candidate images not pulled or tested |
| Official biomedical portals | Baseline/update data, PMC full text, MeSH and identifier services | Official documentation and release notices | Actual data archives not downloaded in this inventory |
| Standards/research documentation | Metrics, XML, OAI-PMH, RDF, ranking and vector-index methods | Primary documentation and papers | Implementation behavior still needs local verification |

## 14. License and reuse policy

1. Publicly viewable source is not automatically reusable.
2. Record the license at the exact repository revision and the license of every transitive dependency.
3. Record model-weight license separately from code license.
4. Record dataset and article-level content rights separately from software license.
5. Preserve copyright, attribution, NOTICE and patent clauses where required.
6. Do not copy code from a repository with no explicit license unless permission is obtained.
7. Treat UMLS and any vocabulary with source-specific terms as licensed inputs, not unrestricted assets.
8. Keep a Software Bill of Materials and a model/data bill of materials.
9. Re-audit licenses when versions or model revisions change.

## 15. Reuse disposition

| Asset | Disposition now | Gate before adoption |
|---|---|---|
| Official PubMed baseline/update XML | Preferred source data | Verify release, checksums, DTD and import counts |
| PMC full text | Optional corpus enrichment | Per-article reuse rights and official acquisition path |
| MeSH XML/RDF | Preferred terminology candidate | Version/DTD alignment and offline package |
| lxml / streaming XML | Preferred parser candidate | Fixture coverage, malformed-input policy, memory test |
| Biopython Entrez parsers | Alternative parser/reference | Schema coverage and dependency footprint |
| SQLite / FTS5 | Lightweight baseline candidate | Scale benchmark and FTS5 availability |
| Lucene BM25 | Strong lexical benchmark | Offline image, JVM footprint, exact benchmark |
| Tantivy | Strong lexical benchmark | Binding maturity, index/update tests |
| Pyserini/Anserini | Reproducibility/benchmark candidate | Minimal dependency profile and offline build |
| MedCPT encoders | Optional semantic experiment | Model hash, local-only execution, quality/resource gain |
| FAISS | Optional vector engine | Index recall, RAM, build time and offline binary |
| RRF | Fusion candidate | Frozen-set improvement and parameter control |
| Cross-Encoder | Optional reranker | Gain per millisecond and memory cost |
| UMLS | Conditional terminology expansion | Individual account, terms and vocabulary-specific rights |
| External relevance datasets | Supplementary evaluation | Data license and task-fit documentation |
| Docker/OCI offline runtime | Required deployment mechanism | End-to-end no-egress test |

No final retrieval engine, model, vector index, or ranking configuration is selected by this inventory.

## 16. Open verification ledger

The following are explicitly **not yet verified** and must not be described as complete:

- Third-party repository builds and tests.
- Pulling and running candidate container images.
- End-to-end `--network none` execution.
- Full transitive license/SBOM audit for a pinned dependency graph.
- Model weight downloads and SHA-256 manifests.
- CPU/GPU memory and latency measurements.
- Full-corpus ingestion throughput and storage estimate from measured data.
- MRR@10 / Recall@100 / nDCG@10 improvements on frozen SPARK E0.
- Passage-level evidence containment and claim-support accuracy.
- Final SPARK dependency selection.

## 17. Primary source references

The references below are official data, standards, library, model-card, or dataset documentation. They are included to make the register auditable without naming external solution projects.

1. PubMed data downloads, annual baseline and daily update behavior: https://pubmed.ncbi.nlm.nih.gov/download/
2. 2026 PubMed baseline release notice: https://www.nlm.nih.gov/pubs/techbull/jf26/jf26_PubMed_2026_BaselineRelease.html
3. PMC developer APIs and identifier conversion: https://pmc.ncbi.nlm.nih.gov/tools/developers/
4. PMC OAI-PMH policy and permitted full-text access: https://pmc.ncbi.nlm.nih.gov/tools/oai/
5. PMC 2026 distribution change notice: https://pmc.ncbi.nlm.nih.gov/about/new-in-pmc
6. MeSH XML/RDF download documentation: https://www.nlm.nih.gov/databases/download/mesh.html
7. MeSH RDF service: https://id.nlm.nih.gov/mesh/
8. UMLS licensing/access: https://www.nlm.nih.gov/databases/umls.html
9. UMLS 2026AB release details: https://www.nlm.nih.gov/research/umls/knowledge_sources/metathesaurus/release/notes.html
10. NCBI E-utilities: https://www.ncbi.nlm.nih.gov/home/develop/api/
11. Biopython Entrez parsing documentation: https://biopython.org/docs/latest/api/Bio.Entrez.html
12. Lucene BM25Similarity: https://lucene.apache.org/core/10_5_2/core/org/apache/lucene/search/similarities/BM25Similarity.html
13. SQLite FTS5: https://www.sqlite.org/fts5.html
14. Tantivy documentation: https://docs.rs/tantivy/latest/tantivy/
15. FAISS index selection guidance: https://github.com/facebookresearch/faiss/wiki/Guidelines-to-choose-an-index
16. MedCPT technical overview: https://github.com/ncbi/MedCPT
17. Query encoder model card: https://huggingface.co/ncbi/MedCPT-Query-Encoder
18. Article encoder model card: https://huggingface.co/ncbi/MedCPT-Article-Encoder
19. Sentence-transformer retrieve/rerank design: https://sbert.net/examples/sentence_transformer/applications/retrieve_rerank/README.html
20. BioASQ datasets: https://participants-area.bioasq.org/datasets/
21. Scientific claim/evidence dataset license separation: https://github.com/allenai/scifact/blob/master/LICENSE.md
22. Docker build network modes: https://docs.docker.com/reference/cli/docker/buildx/build/
23. Docker Compose build specification: https://docs.docker.com/reference/compose-file/build/
24. Hugging Face offline mode: https://huggingface.co/docs/transformers/installation#offline-mode

---
**Register conclusion:** SPARK now has a structured, technology-only asset inventory and explicit adoption gates. The next activity should be selected only after reviewing this register; this document itself does not start implementation or change the existing evaluation protocol.


## MCP acquisition and connector tooling

MCP is a protocol integration layer, not permission to execute arbitrary discovered servers. The current official protocol defines clients, servers, tools, resources, prompts, discovery, transports and authorization. The official Python SDK v2.4.1 is available as an optional extra and requires Python 3.11+. The exact SDK version is pinned in pyproject.toml.

| Capability | Asset | SPARK disposition |
|---|---|---|
| Client/server protocol | Official MCP Python SDK v2 | Optional adapter; not imported by core CLI |
| Server discovery | Official MCP Registry API | Metadata-only; cache raw response and timestamp |
| Search/pagination | Registry query/list API | Validate schema and pagination |
| Tool discovery | tools/list and JSON schemas | Validate schema, size and capability before invocation |
| Tool invocation | tools/call | Explicit allowlist, bounded time/output and audit |
| Resources/prompts | MCP list/read/get primitives | Treat returned text as untrusted |
| Local transport | STDIO | Locally staged, pinned server in sandbox |
| Remote transport | Streamable HTTP | Disabled in offline evaluation; OAuth/TLS/egress policy required |
| Inspection | MCP Inspector | Development-only; no production credentials |
| Packaging | OCI digest and SBOM | Pin digest, verify provenance and license |
| Execution | Restricted Docker container | Read-only root, non-root, cap-drop, limits, no network by default |

### Safe acquisition lifecycle

1. Query the official registry for metadata only; never run code returned by search.
2. Validate server identity, version, transport, package coordinates and declared capabilities.
3. Inspect source, license, release history, advisories, dependencies and SBOM.
4. Pin an immutable package version or OCI digest; record hashes and provenance.
5. Download/pull only in an explicitly network-enabled staging phase.
6. Verify signatures/provenance and perform static checks before execution.
7. Execute in a dedicated sandbox with non-root UID, read-only root, dropped capabilities, bounded CPU/memory/PIDs/time/output and network disabled unless separately approved.
8. Expose only reviewed tools through a SPARK adapter; validate schemas, enforce timeout/cancellation and audit calls.
9. Treat tool output, resources and prompts as untrusted; never let them rewrite policy or trigger more tools without authorization.
10. Record server ID/version/digest, tool schema, request/result hashes and execution decision.

### Explicit exclusions

- No automatic installation or execution of registry search results.
- No Docker socket mount, host networking or unrestricted outbound network by default.
- No secrets in image layers, command arguments or logs.
- No MCP dependency in the minimal core image.
- No claim of integrated MCP connectors until adapter code and contract tests exist.

### MCP primary references

- Protocol: https://modelcontextprotocol.io/specification/2026-07-28/basic
- Registry: https://registry.modelcontextprotocol.io
- Registry API: https://github.com/modelcontextprotocol/registry/blob/main/docs/reference/api/official-registry-api.md
- Python SDK: https://github.com/modelcontextprotocol/python-sdk/releases
- SDK v2 docs: https://py.sdk.modelcontextprotocol.io/v2/
- Inspector: https://modelcontextprotocol.io/docs/tools/inspector
- Docker network isolation: https://docs.docker.com/compose/how-tos/networking/

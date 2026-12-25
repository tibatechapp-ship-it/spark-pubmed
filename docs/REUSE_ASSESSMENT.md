# SPARK Technical Reuse Assessment

**Snapshot:** 2026-12-25  
**Purpose:** technology-only reuse findings. External solution/project names are intentionally excluded.

## Executive result

The review identified reusable technologies across biomedical ingestion, XML parsing, lexical retrieval, dense retrieval, vector indexing, ranking, evidence provenance, evaluation, storage and offline packaging.

This is a static due-diligence assessment. No external source repository was cloned or executed as part of this review. Therefore, no third-party build, test, offline-runtime, performance, or SPARK-quality result is claimed.

## Reuse principles

- Reuse mature, permissively licensed components where the exact version and transitive dependencies are verified.
- Treat model weights, tokenizer files, datasets, article content and source code as separate license-bearing assets.
- Do not copy code from a source without an explicit license or written permission.
- Do not treat public visibility as a reuse license.
- Prefer a SPARK-owned provenance/evidence layer over importing an opaque end-to-end application.
- Select retrieval engines only through controlled E0 comparisons.

## Highest-value technical candidates

| Technical asset | Potential contribution | Current disposition | Required gate |
|---|---|---|---|
| MedCPT encoder and reranker family | Biomedical dense retrieval and bounded reranking | Optional experiment | Pin revisions, hash weights, prove local-only execution and measure quality/resource trade-off |
| Lucene BM25 | Mature lexical retrieval | Benchmark candidate | Offline build, corpus benchmark, JVM footprint |
| Tantivy | Embedded lexical retrieval | Benchmark candidate | Binding maturity, update behavior, benchmark |
| SQLite FTS5 | Lightweight lexical baseline | Baseline candidate | Verify FTS5 build and benchmark scale |
| FAISS | Exact and approximate vector search | Optional vector candidate | Recall, memory, build-time and offline tests |
| MeSH XML/RDF | Biomedical concept vocabulary and hierarchy | Preferred terminology candidate | Match release/DTD and stage local snapshot |
| UMLS terminology sources | Cross-vocabulary concepts and synonyms | Conditional | Individual license and vocabulary-level rights review |
| lxml / streaming XML | Large-file record parsing | Preferred parser candidate | Compressed input, malformed input and memory tests |
| Biopython Entrez parsing | Alternative/reference parsing | Candidate | Schema coverage and dependency footprint |
| RRF and Cross-Encoder | Hybrid fusion and reranking | Experimental methods | Frozen-set improvement and latency cost |
| Docker/OCI offline runtime | Reproducible isolated execution | Required deployment mechanism | Full workflow with egress blocked |

## License findings

- Some candidate software and model assets have clear permissive or public-domain license declarations, but the exact release and all transitive dependencies still require verification.
- UMLS access is licensed to individuals; some source vocabularies can impose additional terms.
- Dataset licenses and article-level full-text reuse rights are independent of the software license.
- An absent license means no permission to copy or redistribute code should be assumed.

## Platform coverage

The technical scan covered:
- Public source-code hosting: repository metadata, tracked source trees, manifests, tests, Docker declarations and license files where accessible.
- Model hubs: model cards, declared weight licenses, tokenizer/configuration and artifact availability.
- Dataset hubs and evaluation portals: biomedical questions, document sets, relevance annotations and evidence labels.
- Container and build documentation: image/runtime packaging, build network modes, offline operation and provenance.
- Official biomedical data services: PubMed baseline/update files, PMC APIs, identifier conversion, MeSH and terminology access.
- Primary library and standards documentation: parsing, lexical search, vector indexing, ranking, storage and evaluation.

## What remains unverified

- External source builds and tests at pinned revisions.
- Exact container images and offline execution.
- Complete transitive license and vulnerability inventory.
- Model downloads, artifact hashes and local-only inference.
- CPU/GPU resource measurements.
- Corpus-scale indexing throughput and index size.
- Retrieval quality improvement on frozen SPARK E0.
- Evidence containment and claim-support accuracy.

The complete item-level register and acceptance gates are in [SPARK_TECHNICAL_ASSET_REGISTER.md](SPARK_TECHNICAL_ASSET_REGISTER.md), [SPARK_TECHNICAL_ASSET_CATALOG.csv](SPARK_TECHNICAL_ASSET_CATALOG.csv), and [SPARK_ASSET_AUDIT_METHOD.md](SPARK_ASSET_AUDIT_METHOD.md).

## Conclusion

No engine, model, vector index, or ranking configuration is selected by this assessment. The register is the technology inventory needed to make the later development plan evidence-led.
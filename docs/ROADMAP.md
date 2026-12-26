# SPARK roadmap and evidence gates

This roadmap defines sequencing, not dates. A stage advances only when its acceptance evidence is available.

## Foundation
- [x] Establish project scope and repository contribution rules.
- [x] Add a minimal Python package and CI scaffold.
- [x] Establish the Python-first package identity and optional integration boundaries.
- [x] Review the foundation pull request.
- [x] Select and document a project license after ownership is confirmed (MIT, 2026-12-25).

## Positioning and competitive intelligence
- [x] Publish the competitive landscape with per-project reuse decisions (`docs/COMPETITIVE_LANDSCAPE.md`, verified 2026-12-26).
- [ ] Align E0 query authoring and metrics with one external biomedical benchmark (BioASQ document-retrieval query style) while keeping SPARK judgments independent.
- [ ] Add the Europe PMC metadata adapter to the later-research backlog with its license and rate-limit review (prior art recorded in the landscape document).

## E0 — independent evaluation protocol
- [x] Define the target record-retrieval task and query format in `docs/E0_EVALUATION_PROTOCOL.md`.
- [x] Specify independent query authoring, blinding, eligibility, and leakage controls.
- [x] Specify dual relevance judgments, adjudication, and the R/N/U label scale.
- [x] Specify candidate pooling, judgment coverage, and pooled Recall@100 interpretation.
- [x] Define MRR@10, pooled Recall@100, denominator rules, and supporting operational metrics.
- [x] Add query, judgment, and freeze-manifest templates under `docs/e0/`.
- [ ] Populate and approve 50 eligible independent queries (validator: `spark validate-e0`).
- [ ] Build the blinded candidate pool and complete two independent judgments plus adjudication.
- [ ] Identify the exact PubMed corpus release and record artifact checksums (release identified as pubmed26; full per-artifact checksum verification completes with the E1 import).
- [x] Validate metric implementation and denominator/coverage tests (coverage metrics, zero-result denominator rule, and a fail-closed top-100 coverage gate in `src/spark/evaluation.py`, 2026-12-26).
- [x] Add automated query-set validation for the population step: template header, target count, UTC authoring, restricted anchors, leakage checks (`spark validate-e0`, 2026-12-26).
- [ ] Freeze the query set, criteria, pool, judgments, corpus identity, and hashes before retrieval tuning.

**Current E0 status:** protocol drafted; metric coverage reporting and automated query-set validation in place; evaluation data are empty templates; no benchmark set is frozen.

## E1 — reproducible PubMed baseline
- [x] Implement streaming PubMed XML and gzip parsing with per-record memory release.
- [x] Implement transactional SQLite/FTS5 storage and duplicate-PMID updates.
- [x] Reject empty/missing input rather than reporting a false successful import.
- [x] Record parsed, imported and skipped-empty counts.
- [x] Add bounded metadata-only PubMed E-utilities search (esearch + esummary; fail-closed HTTPS, response-size caps, no corpus download or execution).
- [x] Guarantee deterministic retrieval output order (BM25 ties break by ascending PMID) for reproducible frozen rankings.
- [x] Record the baseline release identity from the official NLM listing: pubmed26, artifact count, numbering integrity, README checksum and sampled published MD5 sidecars (`spark baseline-manifest`, manifest `docs/e1_baseline_manifest_pubmed26.json`, 2026-12-26).
- [ ] Record exact per-artifact byte sizes, per-artifact published MD5 values, and local SHA-256 checksums during the baseline import run.
- [ ] Run a complete baseline import and verify counts against the source release.
- [ ] Measure indexing time, peak memory, and index size.
- [ ] Run the frozen evaluation and report MRR@10, pooled Recall@100, and query-level latency.

**Current E1 status:** implementation and synthetic regression tests exist; official pubmed26 release identity recorded (metadata only); no complete official PubMed baseline import or performance benchmark is claimed.

## E2 — retrieval engine decision
- [ ] Compare candidate engines on the same corpus and frozen evaluation (SQLite FTS5 baseline versus Tantivy and at least one lexical alternative used by comparable projects).
- [ ] Include operational cost, reproducibility, dependency footprint, and failure behavior.
- [ ] Select an engine only after publishing measured results.

## Reusable retrieval adapters
- [x] Add staged MeSH descriptor ingestion and exact preferred-term/synonym expansion.
- [x] Add local-only Sentence Transformers embedding adapter.
- [x] Add bounded local-only Cross-Encoder reranking adapter.
- [x] Add exact cosine search through optional FAISS CPU bindings.
- [ ] Verify model/package licenses and immutable artifact hashes for the selected model set.
- [ ] Execute optional vector adapter tests with the native dependency in CI.
- [ ] Benchmark lexical, hybrid, semantic and reranked retrieval on the frozen corpus.
- [ ] Compare quality, index size, memory, latency and CPU/GPU cost.

## MCP and external tool integration
- [x] Add bounded metadata-only search of the official MCP registry.
- [x] Filter registry results to active latest versions and preserve execution-disabled status.
- [ ] Design the SPARK MCP server surface (search, evidence verification, capsule creation) using the integration patterns recorded in the competitive landscape.
- [ ] Review candidate server source, package provenance, license and transitive dependencies.
- [ ] Verify artifact hashes, SBOM and signatures.
- [ ] Design and test isolated container execution, resource limits and explicit tool allowlists.
- [ ] Add schema-validated, bounded and audited tool invocation only after all approval gates pass.

## Later research
- [ ] Controlled lexical improvements and failure analysis.
- [ ] Europe PMC metadata adapter as the first external source beyond PubMed, after the E1 baseline.
- [ ] PMC full-text ingestion and evidence-conflict analysis as a later milestone.
- [ ] Biomedical entity linking and terminology expansion beyond exact MeSH synonyms.
- [ ] Hybrid retrieval fusion and candidate-pool tuning, only after E0 freeze.
- [ ] Optional candidate-provider bridge for systematic-review screening tools (see landscape document), only after measured Recall@100 exists.

## Non-goals until separately approved
- Clinical decision support.
- Treating passage matching as proof of scientific support.
- Unmeasured claims of full-PubMed scale or production readiness.
- Automatic installation or execution of discovered MCP servers.

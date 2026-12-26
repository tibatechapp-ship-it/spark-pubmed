# SPARK — Comprehensive Engineering Audit

**Audit snapshot:** 2026-12-26  
**Repository:** `tibatechapp-ship-it/spark-pubmed`  
**Audited base:** `main` at `05bd25bff5eca04b033430ddc273b4a5e6ad3e36`  
**Additional reviewed change:** PR #10, head `4765c9fc57f76331acf3fc485f49c59e49463bd3`  
**Status:** evidence-backed audit snapshot; not a declaration of full-repository audit completion.  
**Change boundary:** documentation only. No application code, tests, dependencies, or `main` files changed by this audit branch.

## 1. Executive assessment

SPARK has moved beyond a scaffold. The default branch contains a functioning Python CLI foundation for streaming PubMed XML/GZIP ingestion, SQLite/FTS5 indexing, lexical retrieval, exact MeSH term expansion, metadata-only PubMed search, evidence-string verification, and reproducibility manifests. Optional adapters exist for local embeddings, FAISS exact cosine search, and Cross-Encoder reranking. MCP support is currently registry metadata discovery only.

The project is **not yet a validated biomedical retrieval product**. The official PubMed baseline has not been fully downloaded/imported; the E0 query set and judgments are not populated/frozen; the semantic/vector/reranking adapters are not integrated into a complete search pipeline; release-scale MeSH ingestion is not proven; and full offline/resource-constrained corpus operation is unverified.

The strongest current design choice is the evidence-gate philosophy: no engine/model winner or retrieval-quality claim before a frozen evaluation. Preserve it.

## 2. Live repository state

- Default branch: `main`; audited SHA: `05bd25bff5eca04b033430ddc273b4a5e6ad3e36`.
- Repository is private; package is `spark-retrieval`, import/CLI namespace is `spark`.
- Python core declares 3.12–3.15 support.
- PR #10 is open, non-draft, based on `main`; head `4765c9fc57f76331acf3fc485f49c59e49463bd3`. Its CI run #51918481060 completed successfully.
- PR #8 and #9 are merged. PR #4, #3, and #2 are closed without merge. Their prior content must not be presumed present unless independently found on `main`.
- The branch list returned 11 branches at the time of inspection.
- The audited `main` commit has a successful CI push run (#51913246292) and a successful Railway status. The status endpoint exposed Railway status, not a complete set of branch protection/check requirements.

## 3. What is implemented versus claimed

| Capability | Verified implementation | Not established |
|---|---|---|
| Intake | ElementTree streaming of `PubmedArticle`; GZIP by `.gz` suffix; per-file SQLite transaction; PMID upsert | Full baseline import; daily update orchestration; delete handling; release-wide reconciliation |
| Index/store | SQLite `docs` and FTS5 table | Schema migration/versioning, immutable snapshots, multi-writer scale |
| Lexical recall | Quoted FTS5 query builder; SQLite BM25; deterministic PMID tie-break | Biomedical relevance, analyzer suitability, field boosts, robust query parsing |
| MeSH | Descriptor records, terms and tree-number storage; exact-term expansion | Qualifiers/SCRs, annual+daily release lifecycle, complete hierarchy semantics |
| Semantic | Local-only Sentence Transformers embedding adapter | Model quality, corpus embedding pipeline, vector persistence lifecycle |
| Vector | FAISS `IndexFlatIP` exact cosine baseline with ID sidecar | ANN decision, atomic paired persistence, update/delete synchronization |
| Fusion | Weighted RRF helper and contribution trace | End-to-end channel orchestration and evaluated weights |
| Rerank | Local bounded Cross-Encoder adapter | Integrated candidate pipeline and measured gain/latency |
| Evidence | Record SHA-256 recomputation and exact abstract substring offsets | Original-source byte/field provenance, citation graph, claim-support validation |
| PubMed API | Bounded E-utilities esearch/esummary metadata lookup | Offline behavior and corpus ingestion; results are explicitly not verified evidence |
| MCP | Bounded metadata-only registry search; execution disabled | Server acquisition, sandbox execution, approved tool invocation |
| Capsule | Content-addressed manifest and file hash verification | Digital signature, trusted timestamp, signed provenance |
| Runtime | Non-root Docker image and no-network CLI smoke test | Full workload with read-only root, dropped capabilities, resource limits and staged corpus |
| Evaluation | MRR@10 and pooled Recall@100 implementation; PR #10 adds coverage reporting and query CSV validation | 50 approved queries, dual judgments, adjudication, frozen qrels, independent holdout, measured relevance |

## 4. Critical findings

### P0 — PubMed delete/update integrity is incomplete

`src/spark/ingest.py` handles `PubmedArticle` records and updates an existing PMID. It does not handle PubMed deletion records in the inspected path. It also exposes a per-file importer, not a release/update orchestrator with ordered replay, checkpointing, delete application, and atomic snapshot promotion. This can leave stale or partially updated records while the database appears usable.

**Required:** parse baseline and update record types separately; process update files in source sequence; implement idempotent upsert/delete; stage into a new snapshot; validate counts and checksums; promote atomically only after all gates pass.

### P1 — Redirect validation occurs after network redirection

`src/spark/mcp_registry.py` and `src/spark/fetch.py` call `urllib.request.urlopen`, then inspect `response.geturl()`. The default opener may follow redirects before the final URL is checked. Rejecting the final response does not undo a request already sent to an untrusted destination. The same pattern is present in the baseline metadata fetch added on PR #10.

**Required:** disable automatic redirects; validate every Location target before issuing the next request; reject private, loopback, link-local and reserved destinations after DNS resolution; mitigate DNS rebinding/TOCTOU; test redirect chains and internal targets. Apply egress policy as defense in depth.

### P1 — Empty-but-parsed imports can look successful

The importer rejects zero parsed `PubmedArticle` elements, but it can return a normal result when parsed records are all skipped because title and abstract are empty. This contradicts the stated non-empty-import contract.

**Required:** define accepted-record minimums and explicit partial/empty outcomes; fail closed unless the caller explicitly permits a partial import; test all-empty and mostly-invalid inputs.

### P1 — Retrieval channels are adapters, not a complete hybrid system

The current CLI search path calls FTS5 lexical retrieval. Semantic encoding, FAISS search and Cross-Encoder reranking are separate functions. RRF exists as a helper, but the inspected CLI does not orchestrate lexical+dense candidate generation, deduplication, fusion, reranking and provenance as one pipeline.

**Required:** after E0 freeze, add a single retrieval orchestration boundary with typed channel outputs, stable PMID deduplication, candidate-depth accounting, RRF trace and optional rerank stage.

### P1 — E0 is still not frozen

The E0 protocol is explicit, but the repository roadmap says the query and judgment templates remain empty. PR #10 adds useful automated query validation and coverage fields, but does not create independent queries, dual assessments, adjudication, or a freeze manifest. The CLI evaluation path does not expose the new `require_topn_coverage` option; the default remains false.

**Required:** complete independent query authoring, eligibility review, anchor verification, blinded pool, two assessors, adjudication, complete coverage and corpus hashes; then freeze immutable artifacts. Expose an explicit strict-coverage CLI switch and make the acceptance workflow invoke it.

### P1 — MeSH coverage and version lifecycle are incomplete

The inspected parser imports `DescriptorRecord` terms and tree numbers. NLM MeSH also includes qualifiers and Supplementary Concept Records (SCR); SCR data are updated daily while descriptor/qualifier XML is annual. The current tables do not show a release manifest or safe replacement/removal strategy for records absent from a newer snapshot.

**Required:** version each MeSH release; ingest descriptor, qualifier and SCR record classes; validate against the matching DTD; preserve tree relationships and provenance; apply daily SCR deltas; test snapshot replacement and rollback.

### P1 — Evidence verification is narrower than scientific evidence

`verify_evidence` proves that a normalized quote occurs in the stored abstract and that the normalized record hash matches. It does not prove that the quote supports a scientific claim, nor does it preserve a byte-level pointer into the original XML archive. This limitation is correctly documented but must remain explicit in user-facing contracts.

**Required:** preserve source archive/artifact identity, original record identity, normalized field derivation, offsets in a versioned text representation, and article-level reuse/license metadata where full text is later added.

## 5. Architectural and operational observations

- SQLite FTS5 is a useful embedded baseline, not a proven full-corpus winner. FTS5's default `unicode61` tokenizer and built-in BM25 have specific semantics; tokenization and ranking must be tested on biomedical identifiers, Greek letters, hyphens, gene/protein names and dosage expressions.
- The current FTS5 schema uses equal field treatment in the inspected query. No title/abstract/MeSH field-weight policy is exposed.
- MeSH is imported into a table but no explicit release identity, descriptor graph version, or daily delta checkpoint was observed.
- FAISS save writes the index and identifier sidecar as separate files. A crash between writes can leave an inconsistent pair. Load checks row count but not a joint manifest/hash.
- Run Capsule detects accidental/tampered file changes relative to its manifest, but the manifest is not signed and can be rewritten together with its digest.
- Docker uses a multi-stage Python 3.15 slim build and non-root runtime. CI verifies a no-network `--help` invocation, not the corpus workload or the complete hardening profile.
- CI tests 3.12–3.15 core; FAISS is tested on 3.14; MCP SDK is tested on 3.15. Semantic adapter execution is not represented by a dedicated CI job in the inspected workflow.
- The optional extras pin Sentence Transformers and FAISS versions but intentionally exclude Python 3.15. This is a compatibility boundary, not a reason to downgrade the core Python target.
- No quantitative coverage report or retrieval benchmark result was found in the reviewed evidence.

## 6. Recommended direction

Retain the Python integration layer, current CLI, SQLite/FTS5 baseline, source hash primitives, and metadata-only external discovery. Do not replace the current lexical engine before E0. Fix ingestion integrity and network redirect handling first. Complete E0, then compare lexical engines under identical corpus/query/analyzer settings. Evaluate a biomedical dual-encoder and cross-encoder as optional, locally staged channels. Keep FAISS Flat as an exact vector reference; compare ANN only after exact quality/latency/memory baselines. Use official MeSH XML/RDF assets and add SCR lifecycle. Keep MCP discovery separate from server acquisition and sandboxed execution.

## 7. Audit coverage and limitations

Inspected live repository metadata, branches, PR states, commit identities, README, roadmap, capability architecture, E0 protocol, technical asset register/catalog/method, MCP design document, project metadata, Dockerfile, CI workflow, and the core ingestion, retrieval, semantic, vector, rerank, MeSH, provenance, MCP, fetch, configuration, evaluation, query-validation and capsule modules. Reviewed PR #10 changed-file list and patches and its Actions job summaries.

**Not fully verified:** a recursive file tree for the private repository was not available through the connected GitHub read interface used in this audit. Consequently, this report does not claim that every file, test, fixture, workflow, compose file or historical branch was exhaustively inspected. No local checkout, full test execution, full corpus import, adversarial network test, MeSH release import, or performance benchmark was performed by this audit. PR #10 CI evidence is a real remote run; its test outcomes are not represented as locally reproduced.

## 8. Release-readiness conclusion

**Current status: engineering prototype / retrieval core foundation. Not benchmark-validated; not full-corpus verified; not production-ready.**

The blockers are data correctness, frozen independent evaluation, end-to-end hybrid orchestration, MeSH lifecycle, secure network boundaries, and full offline/resource measurements—not lack of more feature names or more dependencies.

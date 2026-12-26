# SPARK — Audit Evidence and Source Register

**Audit date:** 2026-12-26  
**Audited base:** `main@05bd25bff5eca04b033430ddc273b4a5e6ad3e36`  
**PR under review:** #10, `4765c9fc57f76331acf3fc485f49c59e49463bd3`  
**Follow-up verification:** `docs/SPARK_CLAIM_VERIFICATION.md` records a later local clone and independent test/probe pass; its scope and evidence limitations are distinguished below.

## 1. Live GitHub evidence

| Evidence | Observed result | Reference |
|---|---|---|
| Repository metadata | Private; default branch `main`; package repository identity confirmed | https://github.com/tibatechapp-ship-it/spark-pubmed |
| Main audited commit | `05bd25bff5eca04b033430ddc273b4a5e6ad3e36` | https://github.com/tibatechapp-ship-it/spark-pubmed/commit/05bd25bff5eca04b033430ddc273b4a5e6ad3e36 |
| PR #10 | Open, non-draft, based on main; head `4765c9fc57f76331acf3fc485f49c59e49463bd3`; 11 changed files | https://github.com/tibatechapp-ship-it/spark-pubmed/pull/10 |
| PR #10 CI | Run #51918481060 completed success; seven jobs: Python 3.12–3.15, FAISS, MCP SDK, container | https://github.com/tibatechapp-ship-it/spark-pubmed/actions/runs/51918481060 |
| Main CI | Push run #51913246292 completed success | https://github.com/tibatechapp-ship-it/spark-pubmed/actions/runs/51913246292 |
| PR #8 | Merged; bounded PubMed metadata search and E1 hardening | https://github.com/tibatechapp-ship-it/spark-pubmed/pull/8 |
| PR #9 | Merged; technology positioning and roadmap update | https://github.com/tibatechapp-ship-it/spark-pubmed/pull/9 |

## 2. Repository files inspected

- `README.md`, `pyproject.toml`, `Dockerfile`, `.github/workflows/ci.yml`.
- `docs/ROADMAP.md`, `docs/E0_EVALUATION_PROTOCOL.md`, `docs/SPARK_CAPABILITY_ARCHITECTURE.md`.
- `docs/TECHNICAL_ASSETS.md`, `docs/SPARK_TECHNICAL_ASSET_REGISTER.md`, `docs/SPARK_TECHNICAL_ASSET_CATALOG.csv`, `docs/SPARK_ASSET_AUDIT_METHOD.md`, `docs/MCP_INTEGRATION_AND_ACQUISITION.md`.
- Core modules: `ingest.py`, `retrieval.py`, `semantic.py`, `vector_index.py`, `rerank.py`, `mesh.py`, `provenance.py`, `mcp_registry.py`, `fetch.py`, `config.py`, `evaluation.py`, `run_capsule.py`, `cli.py`.
- PR #10 changed files and patches: E0 coverage, query validator, baseline manifest, config, docs and tests.
- PR #10 Actions job summaries: all seven jobs completed successfully.

## 3. Repository claims that remain unverified

- Full PubMed26 artifact download and complete import.
- All per-artifact published MD5 and local SHA-256 values.
- Full corpus parsed/accepted/duplicate/rejected counts.
- Index build duration, throughput, peak RSS and index size.
- Frozen E0 query/qrels/dual-judgment/adjudication data.
- MeSH production-release and daily SCR coverage.
- Semantic model quality and full offline loading across supported profiles.
- End-to-end hybrid retrieval and reranker gains.
- MCP redirect/DNS adversarial tests and any server sandbox execution.
- Full offline corpus workload with resource limits.

## 4. External technical sources reviewed

1. NLM PubMed data download guidance: baseline is a complete snapshot; daily update files include new, revised and deleted citations and must be applied in numerical order.  
   https://pubmed.ncbi.nlm.nih.gov/download/  
   https://pubmed.ncbi.nlm.nih.gov/help/
2. NLM MeSH download guidance: descriptor/qualifier XML annual; SCR XML and RDF updates daily; XML, RDF and other data formats are available.  
   https://www.nlm.nih.gov/databases/download/mesh.html  
   https://www.nlm.nih.gov/mesh/xml_data_elements.html
3. MCP security best practices: SSRF, redirect validation, internal IP restrictions and DNS rebinding/TOCTOU.  
   https://modelcontextprotocol.io/docs/2026-07-28/tutorials/security/security_best_practices
4. Apache Lucene official release page: Lucene 10.6.1 latest in this snapshot (2026-12-08), Apache-2.0.  
   https://lucene.apache.org/core/downloads/  
   https://lucene.apache.org/core/corenews.html
5. Tantivy Python bindings PyPI metadata: release uploaded 2026-10-22; Python >=3.11; MIT.  
   https://pypi.org/project/tantivy/
6. Sentence Transformers PyPI: 6.3.0 current in this snapshot (2026-11-11); Apache-2.0; Python >=3.10, classifiers through 3.14; documented PyTorch/Transformers requirements.  
   https://pypi.org/project/sentence-transformers/
7. FAISS CPU PyPI: 1.16.1 (2026-12-04); package metadata says Python >=3.10, but the published wheels inspected cover cp310–cp314 and no cp315 wheel was found; MIT AND BSD-3-Clause; no PyPI provenance shown for this release.  
   https://pypi.org/project/faiss-cpu/1.16.1/
8. MedCPT technical architecture: query encoder + article encoder dense retriever and separate Cross-Encoder reranker; model card lists public-domain license.  
   https://github.com/ncbi/MedCPT  
   https://huggingface.co/ncbi/MedCPT-Query-Encoder
9. SQLite FTS5 tokenizer and BM25 semantics: default Unicode61 tokenization and lower-is-better BM25 values.  
   https://www.sqlite.org/fts5.html
10. Docker rootless and seccomp documentation.  
    https://docs.docker.com/engine/security/rootless/  
    https://docs.docker.com/engine/security/seccomp
11. `ir-measures` documentation: standardized IR measures including nDCG, P@k and judged coverage.  
    https://ir-measur.es/en/latest/
12. DuckDB Python and Apache Arrow/Parquet documentation for optional analytical processing.  
    https://duckdb.org/docs/stable/clients/python/overview  
    https://arrow.apache.org/docs/python/parquet/
13. OpenTelemetry Python documentation: traces and metrics stable; Python 3.10+ support.  
    https://opentelemetry.io/docs/languages/python/

## 5. Evidence grades

- **A — live primary evidence:** GitHub commit/PR/CI metadata, exact repository source files, official NLM/SQLite/Docker/MCP documentation.
- **B — project assertion:** README, roadmap, architecture and PR descriptions; used as claims to compare against code, not as proof by themselves.
- **C — candidate due diligence:** package/model metadata and external library docs; establishes published compatibility/licensing information, not SPARK integration.
- **D — not verified:** full corpus, local runtime, full tree coverage, performance, E0 judgment completion, security adversarial tests.

## 6. Audit limitations

The initial audit pass used GitHub repository metadata, selected exact files, PR diffs and CI job summaries; that pass did not have a recursive tree listing or local checkout, so it was not exhaustive. A subsequent follow-up verification, documented in `SPARK_CLAIM_VERIFICATION.md`, reports a local clone with 56 tracked files, inspection of 14 source modules and 13 test files, 76 tests run (2 skipped), and independent reproduction of the listed probes. These are separate evidence passes, not contradictory claims.

The follow-up document does not include the raw test log or the standalone PROBE script/output as committed artifacts. Therefore those local execution claims are recorded but are not independently reproducible from this repository snapshot alone. CI evidence is independently queryable from GitHub. Full PubMed26 import, full-scale performance, daily update/recovery, complete MeSH lifecycle, frozen E0 judgments, and full adversarial DNS-rebinding tests remain unverified; the audit must not be labeled operationally complete until those gates are closed.

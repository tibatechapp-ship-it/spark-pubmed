# SPARK — Audit Evidence and Source Register (v3)

**Audit date:** 2026-12-26  
**Reviewed main:** `7e101ea926ee62bd2b7938953a998dce861af336`  
**CI run:** #278 / `51965338685`  
**Audit branch:** documentation-only; source code and runtime data unchanged.

## 1. Live repository state

| Evidence | Observed state | Reference |
|---|---|---|
| Repository | Private repository; default branch main | https://github.com/tibatechapp-ship-it/spark-pubmed |
| Latest inspected main commit | `7e101ea926ee62bd2b7938953a998dce861af336` | https://github.com/tibatechapp-ship-it/spark-pubmed/commit/7e101ea926ee62bd2b7938953a998dce861af336 |
| PR #10 | Merged | https://github.com/tibatechapp-ship-it/spark-pubmed/pull/10 |
| PR #11 | Merged | https://github.com/tibatechapp-ship-it/spark-pubmed/pull/11 |
| PR #12 | Merged | https://github.com/tibatechapp-ship-it/spark-pubmed/pull/12 |
| PR #13 | Merged | https://github.com/tibatechapp-ship-it/spark-pubmed/pull/13 |
| PR #14 | Merged; coordinator and snapshot implementation | https://github.com/tibatechapp-ship-it/spark-pubmed/pull/14 |
| Open PR search | No open PRs returned at audit time | GitHub PR search scoped to this repository |
| Current CI | 7/7 jobs successful | https://github.com/tibatechapp-ship-it/spark-pubmed/actions/runs/51965338685 |

## 2. CI log evidence

| Job | Result | Detail |
|---|---|---|
| Python 3.12 | Success | 187 tests, 5 skipped; lint, compileall, sdist/wheel build |
| Python 3.13 | Success | 187 tests, 5 skipped; lint, compileall, sdist/wheel build |
| Python 3.14 | Success | 187 tests, 5 skipped; lint, compileall, sdist/wheel build |
| Python 3.15 | Success | 187 tests, 5 skipped; lint, compileall, sdist/wheel build |
| Optional vector | Success | 3 FAISS tests passed on Python 3.14 |
| Optional MCP SDK | Job success, test skipped | SDK 2.4.1 installed; `test_client_calls_in_process_server` skipped |
| Container | Success | Docker image build, Compose validation, no-network `--help` smoke |

The MCP skip was confirmed in the job log after the package installation succeeded. The test imports `ClientSession`, `FastMCP`, and `create_connected_server_and_client_session`; the current SDK v2 testing guide demonstrates `Client(MCPServer)` instead.

## 3. Current files and code paths inspected

- Project/runtime: `README.md`, `pyproject.toml`, `Dockerfile`, `compose.yaml`, `.github/workflows/ci.yml`.
- Architecture/planning: `SPARK_CURRENT_ARCHITECTURE.md`, `SPARK_TARGET_ARCHITECTURE.md`, `SPARK_GAP_AND_RISK_REGISTER.md`, `SPARK_DEVELOPMENT_ROADMAP.md`, `SPARK_TECHNOLOGY_DECISIONS.md`, `SPARK_ACCEPTANCE_CRITERIA.md`, `SPARK_AUDIT_EVIDENCE.md`, `TECHNICAL_ASSETS.md`, technical asset register and CSV.
- Ingestion/snapshot: `ingest.py`, `source_manifest.py`, `update_coordinator.py`, `ingest_journal.py`, `snapshot_manager.py`, `integrity.py`.
- Retrieval/evidence: `retrieval.py`, `semantic.py`, `vector_index.py`, `rerank.py`, `mesh.py`, `provenance.py`, `run_capsule.py`.
- External boundaries/evaluation: `fetch.py`, `http_safe.py`, `mcp_registry.py`, `evaluation.py`, `eval_harness.py`, `e0_queries.py`, `baseline.py`, `config.py`, `cli.py`.
- Principal tests inspected: coordinator, CLI, TREC harness, E0 validator, baseline manifest, retrieval safety, configuration, MCP registry, vector adapter, MCP SDK optional integration and capsule.

## 4. Key source observations

| Claim | Evidence path | Observed fact |
|---|---|---|
| Coordinator exists | `src/spark/update_coordinator.py#L337-L360` | `run_ingestion` plans, applies, validates and promotes |
| Coordinator is active CLI path | `src/spark/cli.py#L147-L149` | **False**; `ingest` dispatch calls legacy `ingest_file` |
| Empty update rejected | `src/spark/update_coordinator.py#L252-L288` | **Not guaranteed**; check is `events == 0`, not accepted records |
| Source bytes match hash | `source_manifest.py#L197-L228` + `update_coordinator.py#L252-L253` | **Not proven**; path is hashed then reopened |
| Snapshot crash matrix covered | `snapshot_manager.py#L118-L168`; `tests/test_update_coordinator.py#L184-L221` | **Not proven**; mid-file crash and manual rollback tests exist |
| FTS one-to-one consistency | `integrity.py#L100-L108` | **Not fully proven**; count + orphan checks do not enforce uniqueness/reverse membership |
| MCP SDK v2 test runs | `tests/test_mcp_sdk_optional.py#L10-L26` + CI log | **False** in run #278; test skipped |
| E0 frozen | `docs/e0/queries.template.csv` | **False**; header only |
| Hybrid search integrated | `cli.py`, `retrieval.py`, `semantic.py`, `rerank.py` | **False**; CLI search uses FTS5; other modules are separate adapters/helpers |
| MeSH lifecycle complete | `mesh.py` | **False**; DescriptorRecord-only, unversioned table |

## 5. External technical sources reviewed

1. NLM PubMed baseline and daily update rules: https://pubmed.ncbi.nlm.nih.gov/download/  
   Baseline is a complete snapshot; daily updates contain new, revised and deleted citations and must be loaded in numerical order.
2. NLM MeSH download formats and cadence: https://www.nlm.nih.gov/databases/download/mesh.html  
   Descriptor/qualifier XML is annual; SCR XML and RDF updates are daily Monday–Friday.
3. FAISS CPU 1.16.1 metadata: https://pypi.org/project/faiss-cpu/1.16.1/  
   Release dated 2026-12-04; reviewed classifiers/wheels do not establish Python 3.15 support.
4. Sentence Transformers: https://pypi.org/project/sentence-transformers/  
   Embedding, Cross-Encoder, sparse and multi-vector APIs; upstream recommends Python 3.10+, PyTorch 2.2+ and Transformers 5+.
5. Tantivy 0.27.0: https://pypi.org/project/tantivy/0.27.0/  
   Python >=3.11, MIT; platform wheel/build validation remains required.
6. Apache Lucene 10.6.1: https://lucene.apache.org/core/corenews.html  
   Official release dated 2026-12-08; Java library under Apache-2.0.
7. MCP Python SDK v2 installation: https://py.sdk.modelcontextprotocol.io/get-started/installation/  
   Python 3.11+; v2 is a breaking major release.
8. MCP SDK v2 in-process testing: https://py.sdk.modelcontextprotocol.io/get-started/testing/  
   Demonstrates `Client(MCPServer)` testing.
9. Docker rootless mode: https://docs.docker.com/engine/security/rootless/
10. Docker seccomp: https://docs.docker.com/engine/security/seccomp
11. PubMed Help and DTD/update context: https://pubmed.ncbi.nlm.nih.gov/help/

## 6. Evidence grades

- **A — live primary evidence:** GitHub commit/PR/CI metadata, exact source files, workflow logs, official NLM/SQLite/Docker/MCP documentation.
- **B — project assertion:** README, PR descriptions, roadmap and capability tables; treated as claims to verify, not proof.
- **C — candidate due diligence:** package/model metadata and external technical documentation; establishes published details, not SPARK integration.
- **D — unverified:** full corpus, production-scale resource profile, frozen E0 judgments, complete MeSH release lifecycle, full offline workload and end-to-end retrieval quality.

## 7. Explicit audit limitations

No local clone or local test execution was performed in this v3 pass. CI test results are from GitHub Actions logs. No full PubMed/MeSH corpus or model weights were downloaded. No throughput, latency, memory, disk, recall or ranking-quality measurements were produced. The earlier v2 local clone/probe evidence is tied to its historical commit and must not be silently treated as execution against the current head.

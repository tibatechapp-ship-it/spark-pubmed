# SPARK — Audit Evidence and Source Register

> **[Superseded — 2026-12-27]** هذه النسخة (v2) تجاوزها التدقيق v3 المُنفَّذ: الانسحاب الحالي في `docs/audit-v3/` وحالة التنفيذ في `docs/audit-v3/IMPLEMENTATION_STATUS.md`. تُترك هنا للسجل التاريخي فقط.

**Audit date:** 2026-12-26 (v1 + v2 refresh)  
**Audited base:** `main@05bd25bff5eca04b033430ddc273b4a5e6ad3e36`  
**PRs under review:** #10 `4765c9fc57f76331acf3fc485f49c59e49463bd3`; #11 (this branch); #12 `4cbcc511df24515ffc04d7ae6c92403ee726182d`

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
7. FAISS CPU PyPI: 1.16.1 (2026-12-04); Python >=3.10,<3.15; MIT AND BSD-3-Clause; no PyPI provenance shown for this release.  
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

**Chronology of evidence passes (kept distinct, not contradictory):** the v1 audit pass used GitHub metadata, selected files, PR diffs and CI summaries without a recursive tree or local execution. The v2 pass (this register, §7) added a full local clone, executed tests and committed re-runnable probe artifacts. The two passes are separate evidence layers over the same audited base.

**Remaining limits:** full PubMed26 import, full-scale performance, the complete daily update/recovery cycle, release-scale MeSH lifecycle, frozen E0 judgments, live adversarial DNS-rebinding against PR #12's residual TOCTOU window (G-025), and FAISS generation-pair atomicity beyond PR #12 (G-026) remain unverified; the audit must not be labeled operationally complete until those gates are closed.

## 7. v2 refresh evidence (executed locally, 2026-12-26)

**Local execution (grade A):**

- Full clone of the private repository; 56 tracked files inventoried; all 14 `src/spark/` modules, 13 test files, `ci.yml`, `pyproject.toml`, `Dockerfile`, `compose.yaml`, `.python-version` and `docs/` read.
- Test suite on `main` @ `05bd25b`: `Ran 76 tests in 0.657s — OK (skipped=2)` on Python 3.12.16 (2 faiss skips; the MCP SDK test ran because `mcp` is installed in this environment — consistent with the v1 report's 73/3 split on a machine without `mcp`).
- Test suite on PR #12 @ `4cbcc51`: `Ran 97 tests in 1.690s — OK (skipped=2)`; `ruff 0.17.4` clean; `compileall` clean.
- All fifteen v1 probe scenarios independently reproduced pre-fix (delete-only ValueError; deleted PMID still searchable; no lifecycle tables; structured-abstract `Label` loss; all-empty import silently successful; `mesh_expand` crash on hostile query; config 5000>10 accepted; title quote rejected; capsule `../` recorded and accepted; XXE + billion-laughs blocked by expat 2.11.0; 302 followed with the untrusted host contacted before rejection and no `api_key` forwarded). Post-fix re-run on PR #12: every reproduced failure mode is gone (delete-only succeeds with `deleted: 1`; PMID absent everywhere; `deletion_ledger` present; all-empty raises; hostile MeSH query safe; config contradiction raises; capsule escape rejected by default; fetch rejects untrusted scheme/host before any connection — the untrusted target received zero requests from SPARK code). The probe script and both run logs are committed under `docs/audit_evidence/` (`probe_spark.py`, `PROBE_RESULTS_ON_MAIN.json` — 15/15 defects confirmed on `main`; `PROBE_RESULTS_ON_PR12_BRANCH.json` — 7 fixed behaviors gone on PR #12; console transcripts included), so the local-execution claims are re-runnable from this branch rather than transcript-only.

**Live GitHub state (grade A):**

- PR #10 open non-draft @ `4765c9f` (11 files, +939/−9); CI run #51918481060 success (seven jobs).
- PR #11 open draft; head `24ce34c` adds `SPARK_CLAIM_VERIFICATION.md`; CI successful (seven jobs + GitGuardian).
- PR #12 open draft @ `4cbcc51` (14 files: 1 new module, 9 modified modules, 1 new test file, 2 updated test files, `ci.yml`); pull-request CI run #51942703194 success (seven jobs); its earlier push run was cancelled by `cancel-in-progress` when the PR opened — cancellation, not failure.
- Legacy commit status on the audited `main` SHA: one successful status, context `daring-flow - spark-pubmed` (Railway deployment integration) — this refines v1/v2 check-run findings: the Railway status exists on the legacy Status API only, not among the CI check-runs.
- Branch heads: 13 remote heads at v2 (including the previously empty `fix/spark-audit-verified-fixes` now carrying PR #12).

**External verification (grade C, refreshed):**

- PyPI JSON API: faiss-cpu 1.16.1 (2026-12-04; `requires_python >= 3.10`; wheels cp310–cp314, **no cp315 wheel**); sentence-transformers 6.3.0 (2026-11-11; pure wheel); mcp 2.4.1 (2026-12-23; >= 3.11); tantivy 0.27.0 (2026-10-22; >= 3.11); lxml 6.2.1 (2026-11-30) with 6.1.0 (2026-04-18); ir-measures 0.4.3 (2025-11-25; >= 3.9); duckdb 2.0.1 (>= 3.11.0); bm25s 0.3.17; sqlite-vec 0.1.9; ranx 0.3.21.
- lxml CVE-2026-41066 confirmed: XXE in the default configuration of `iterparse()`/`ETCompatXMLParser`, prior to 6.1.0; fixed in 6.1.0 (2026-04-17). Sources: https://www.cve.org/CVERecord?id=CVE-2026-41066, https://github.com/advisories/GHSA-vfmq-68hx-4jfw, https://lxml.de/changes-6.1.0.html.
- Lucene 10.6.1 released 2026-12-08 (https://lucene.apache.org/core/corenews.html).
- NLM 2027 baseline bulletin: `NotIndexed` value, no DTD change, February 2027 baseline, new FTP generation process with test files (https://www.nlm.nih.gov/pubs/techbull/so26/so26_pubmed_2027_baseline.html). The specific week ("week of 8 February 2027") is not stated on the checked page; only "February 2027" is confirmed.
- MeSH: descriptor/qualifier XML annual; SCR updated daily, Monday–Friday (https://www.nlm.nih.gov/databases/download/mesh.html).
- MCP security best practices (2026-07-28 documentation) covering DNS rebinding/SSRF: https://modelcontextprotocol.io/docs/2026-07-28/tutorials/security/security_best_practices.

**Remaining grade-D items (not verified by anyone, including this audit):** full PubMed26 download/import; ordered daily-update cycle at release scale; performance/memory/disk at scale; release-scale MeSH import incl. SCR deltas; E0 population/freeze; live DNS-rebinding adversarial exercise; MCP server execution. Full claim-by-claim classification of the prior audit reports is preserved in `SPARK_CLAIM_VERIFICATION.md` on this branch.

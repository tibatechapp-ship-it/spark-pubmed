# SPARK — Comprehensive Engineering, Scientific and Competitive Audit

- **Repository:** `tibatechapp-ship-it/spark-pubmed`
- **Owner:** Maged AlGobati
- **Audit Date:** December 30, 2026
- **Base Commit (`main`, unmodified):** `a503d59` (`docs(license): replace MIT with proprietary all-rights-reserved terms (#54)`)
- **Audit/Fix Branch (isolated):** `audit/full-engineering-review-2026-12-30`
- **Open Pull Requests (untouched):**
  - PR #63 (`fix/comparator-quality-contracts` @ `b221253` → `main`) — 14 files, +579/−51, CI 17/17 passing (touches `load_qrels` in `scripts/e0_common.py`; non-overlapping with this branch)
  - PR #62 (`audit/comprehensive-review-fixes-2026-12-29` @ `fa55fa2` → `main`) — 11 files, +582/−96, CI 9/9 passing
  - PR #61 (`ci/e0-trust-report-mode` @ `c6e51a8` → `main`) — 4 files, +145, CI 11/11 passing

## 1. Evidence Classification

| Tag | Environment / Source |
|---|---|
| **[LOCAL-VERIFIED]** | Linux 4.19.0-gvisor x86_64, 2 vCPU, 4.0 GiB RAM, Python 3.11.2, SQLite 3.40.1 (no Docker, no optional extras `ir-measures`, `mcp`, `sentence-transformers`, `faiss`, `tantivy`, `pytest`, `ruff`) |
| **[CI-VERIFIED]** | GitHub Actions `ubuntu-latest` (4 vCPU, 16 GiB RAM, Python 3.12–3.15, Docker, workflow run `52427678905`) |
| **[PRIOR-ARTIFACT]** | Frozen JSON/MD artifacts committed inside `docs/e0/` |
| **[BLOCKED/UNVERIFIED]** | Requires external hardware, full PubMed download, independent human judges, legal counsel, or optional packages |

## 2. Architecture Inventory (`src/spark/` — 34 modules, 10,386 LOC)

| Subsystem | Actual Implementation | Key Modules (LOC) | Status |
|---|---|---|---|
| **Core & Config** | Stdlib-only config, CLI, diagnostics | `cli.py` (583), `doctor.py` (187), `config.py` (119), `__init__.py` (2), `__main__.py` (4) | Complete (`doctor._safe_count` hardened here) |
| **Intake & Journal** | Streaming PubMed XML/gzip ingestion, deletion ledger, rejection ledger, bounded journal | `ingest.py` (948), `ingest_journal.py` (250), `source_manifest.py` (256), `fetch.py` (160), `http_safe.py` (209), `xml_guard.py` (167) | Complete (`ingest.py` D-05 fixed here) |
| **Normalize & Notices** | Arabic normalization, structured abstract extraction, retraction/erratum linkage | `notices.py` (285), `schema_v3.py` (533) | Complete |
| **Index & Snapshots** | SQLite FTS5 (`docs_fts`, `docs_fts_ar`), atomic generation promotion, immutable `SegmentIndex` | `segment_index.py` (1,244), `update_coordinator.py` (730), `snapshot_manager.py` (417), `integrity.py` (392) | Complete (full crash matrix partial) |
| **Recall & Fusion** | Lexical BM25 (`AND`/`OR`/`narrow`), metadata filters, RRF helper | `retrieval.py` (443) | Complete (PR #62 fixes `bool`/LIKE edge cases) |
| **Concepts (MeSH)** | MeSH XML ingest, exact-term synonym expansion | `mesh.py` (224) | Partial (D-06 fixed here; D-07 multi-word/hierarchy open) |
| **Vector & Rerank** | Optional local-only SentenceTransformers, CrossEncoder, FAISS adapters | `vector_index.py` (244), `rerank.py` (82), `semantic.py` (71) | Standalone adapters — **NOT wired into CLI/API** (D-10) |
| **Evidence & Capsule** | Exact substring offset + SHA-256 verification, content-addressed run capsules | `provenance.py` (282), `run_capsule.py` (174) | Complete (`run_capsule.py` D-12 hardened here) |
| **Evaluation & Contract** | TREC CDS loader, bootstrap comparison, E0 query/judgment/corpus validators | `e0_queries.py` (414), `eval_harness.py` (343), `evaluation.py` (209), `benchmark.py` (198), `task_contract.py` (185), `e0_corpus.py` (181), `baseline.py` (179), `judgment_policies.py` (170) | Partial (`eval_harness.py` D-04 fixed here; D-08 stats open; E0 lacks human sign-off) |
| **Bridge / Runtime** | Read-only loopback HTTP API server + MCP tool registry | `api_server.py` (371), `mcp_registry.py` (130) | Complete (`api_server.py` D-01/D-02/D-03 fixed here) |

## 3. Executive Verdict

SPARK is a **well-engineered, stdlib-first lexical retrieval and evidence-provenance core** with unusually disciplined integrity controls (stream-bound SHA-256 hashing, deletion/rejection ledgers, DTD/entity XML guard, exact quote-offset verification, content-addressed capsules, and immutable `SegmentIndex`). Baseline suite passed **583/583 executed tests (12 skipped optional extras)** locally on Python 3.11.2 **[LOCAL-VERIFIED]**; after targeted remediations on this branch, **590/590 executed tests pass (0 failures, 0 errors, 12 skipped)** in 18.65 s **[LOCAL-VERIFIED]**.

However, SPARK is **NOT yet ready for NIH challenge submission**. The principal blockers are:
1. **Retrieval & Ranking Gap (D-10, D-07):** Dense/hybrid/cross-encoder modules (`semantic.py`, `vector_index.py`, `rerank.py`) are not integrated into `retrieval.py`, `cli.py`, or `api_server.py`; MeSH expansion only matches exact full queries.
2. **Search Latency on SQLite FTS5 (Full PMC Run):** On the official 733,328-article TREC CDS 2015 PMC corpus (`24.52 GB` DB), `OR` search took **8,844 s (~295 s/query)** on FTS5 **[PRIOR-ARTIFACT]**. Local benchmarks show `SegmentIndex` is **2.6–2.9× faster** on small corpora with 1.000 top-10 overlap **[LOCAL-VERIFIED]**, but large-corpus `SegmentIndex` latency remains unmeasured here.
3. **Evaluation & Human Sign-off Gap (G-040, G-044):** `docs/e0/` has zero signed human records; `manifest_audit.py` exits `1` with 6 fail-closed gaps **[LOCAL-VERIFIED]**.
4. **Full PubMed Baseline Unverified (G-043):** No complete 1,334-file PubMed baseline import has been executed.
5. **Licensing & Eligibility Review (D-17):** Repository uses `LicenseRef-Proprietary` (all rights reserved; GitHub `NOASSERTION`); owner legal verification against official NIH challenge terms and U.S. prize eligibility is required.

## 4. Document Index

1. `SPARK_COMPREHENSIVE_AUDIT.md` (this report)
2. `SPARK_CODE_REVIEW.md`
3. `SPARK_DATA_INTEGRITY_AUDIT.md`
4. `SPARK_RETRIEVAL_EVALUATION.md`
5. `SPARK_SECURITY_OFFLINE_AUDIT.md`
6. `SPARK_PERFORMANCE_REPORT.md`
7. `SPARK_COMPETITIVE_RESEARCH.md`
8. `SPARK_NIH_READINESS.md`
9. `SPARK_REMEDIATION_LOG.md`
10. `SPARK_FINAL_ACCEPTANCE_REPORT.md`

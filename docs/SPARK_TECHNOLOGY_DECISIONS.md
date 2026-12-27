# SPARK — Technology Decisions and Reuse Register

> **[Superseded — 2026-12-27]** هذه النسخة (v2) تجاوزها التدقيق v3 المُنفَّذ: الانسحاب الحالي في `docs/audit-v3/` وحالة التنفيذ في `docs/audit-v3/IMPLEMENTATION_STATUS.md`. تُترك هنا للسجل التاريخي فقط.

**Review date:** 2026-12-26 (v2 refresh — package metadata re-verified via the PyPI JSON API and official project pages on this date)  
**Status:** candidates and decisions only; no new dependency adoption authorized.  
**Selection rule:** E0 and E1 evidence outrank popularity, benchmark claims from other datasets, and feature lists.

| Technology / asset | Role | Maturity and compatibility evidence (checked 2026-12-26) | License/access | SPARK decision | Integration and acceptance |
|---|---|---|---|---|---|
| Python 3.12–3.15 | Core runtime | CI matrix green on all four minors (PR #10, PR #12 runs) | PSF | Keep core support; optional extras have a narrower boundary (G-028) | Maintain matrix; test package build and CLI on every supported minor |
| ElementTree (stdlib) | Streaming XML parser | In core; expat 2.11.0 locally blocks XXE and entity amplification | Python | Keep as baseline until DTD/fixture needs prove otherwise | DTD/version validation strategy; malformed/truncated and memory tests |
| lxml | XML/DTD validation candidate | Latest 6.2.1 (2026-11-30); CVE-2026-41066 (XXE in `iterparse()`/`ETCompatXMLParser` defaults) fixed in 6.1.0 (2026-04-17, GHSA-vfmq-68hx-4jfw) | BSD-style | Candidate, not selected; if ever adopted, pin ≥ 6.1.0 with entity resolution disabled | Parser correctness/memory comparison; local DTD pinning |
| SQLite + FTS5 | Embedded store + lexical baseline | In core; BM25 + unicode61 semantics documented by SQLite | SQLite project terms | Keep as E1 baseline; no replacement before frozen comparison | WAL/concurrency, tokenization fixtures, integrity, full-corpus metrics |
| Tantivy (Python) | Alternative lexical engine | PyPI: latest 0.27.0, uploaded 2026-10-22, `requires_python >= 3.11`, MIT | MIT | Benchmark candidate only | Local wheel/build matrix for 3.12–3.15, update/delete semantics, E0 quality |
| Apache Lucene 10.6.1 | Alternative lexical engine | Official news: released 2026-12-08; JVM-based | Apache-2.0 | Benchmark candidate only; operationally heavier | Pin JDK; analyzer parity, throughput, index size, packaging |
| Sentence Transformers 6.3.0 | Embedding + Cross-Encoder API | PyPI: uploaded 2026-11-11, pure wheel, `requires_python >= 3.10`; upstream classifiers/tests reach 3.14, 3.15 unproven | Apache-2.0 | Keep optional; exclude 3.15 until the full native stack passes | Lock transitive graph; local-only load (already enforced in code); offline CPU latency/RAM |
| MedCPT query/article encoders | Biomedical dense retrieval | Purpose-built dual encoders for PubMed search; public-domain model card | Verify artifact-by-artifact | Preferred biomedical candidate for E0 comparison; not adopted | Pin revision/tokenizer hashes; Recall@100/MRR/nDCG vs lexical baseline |
| MedCPT Cross-Encoder | Biomedical reranking | Separate second-stage model in published architecture | Model card: public-domain | Preferred reranker candidate after dense comparison | Candidate cap; nDCG/MRR gain, P95 latency, CPU/RAM |
| FAISS CPU 1.16.1 | Exact/ANN vector search | PyPI: uploaded 2026-12-04; `requires_python >= 3.10`; published wheels cp310–cp314 only — no cp315 wheel exists (metadata text alone would admit 3.15) | MIT AND BSD-3-Clause | Keep Flat exact reference on supported minors; no 3.15 extra until wheels appear | Wheel hash/provenance; index+ID manifest; update/delete and exact-recall tests |
| HNSW / IVF / PQ | Approximate indexes | Established families with recall/memory trade-offs | Implementation-specific | Later comparison only vs Flat ground truth | Recall@k, latency, RAM, index size, update behavior |
| RRF | Rank fusion | Deterministic standard; helper already in core | Algorithm | Keep method; no weights selected until evaluated | Typed channels, dedupe, frozen constants, per-contribution trace |
| ir-measures 0.4.3 | Independent metric cross-check | PyPI: uploaded 2025-11-25, `requires_python >= 3.9` | Verify at pin time | Dev/evaluation extra only, after E0 design review | Parity fixtures against SPARK metrics |
| bm25s / ranx | Lightweight BM25/eval utilities | PyPI: bm25s 0.3.17 (2026-11-27); ranx 0.3.21 (2025-08-07) | Per package | Noted alternatives; not selected — duplicate FTS5/ir-measures roles | Only revisit if FTS5 shows a measured deficiency |
| sqlite-vec 0.1.9 | In-SQLite vector search | PyPI: 0.1.9 (2026-03-31) | Per package | Not selected: FAISS Flat already the exact reference; revisit only if storage unification is measured to matter | Exact-recall parity vs FAISS before any adoption |
| Official MeSH XML/RDF | Medical vocabulary | Descriptor/qualifier XML annual; SCR daily (Mon–Fri) per NLM | NLM terms; review reuse conditions | Required source; expand importer lifecycle (G-005/G-006) | DTD-matched release; descriptors/qualifiers/SCR; delta replay and rollback |
| DuckDB 2.0.1 | Local analytical SQL | PyPI: `requires_python >= 3.11.0` | MIT | Optional analytics/benchmark tool; never the operational store | Large Parquet scans, offline install, memory profile |
| Apache Arrow / Parquet | Columnar interchange/snapshots | Documented datasets + pushdown | Apache-2.0 | Export/benchmark use only | Schema evolution, roundtrip, disk/scan metrics |
| OpenTelemetry Python | Traces/metrics | Stable APIs; Python ≥ 3.10 | Apache-2.0 | Optional after a metric contract exists (G-021) | Local exporter test; no external telemetry required |
| MCP Python SDK 2.4.1 | Future MCP client/server surface | PyPI: uploaded 2026-12-23, `requires_python >= 3.11`; pinned optional extra | MIT; verify transitives | Keep optional; no server execution today | Protocol compatibility, auth, cancellation, audit, sandbox boundary |
| OCI/Docker | Runtime isolation | Multi-stage build; hardened compose profile in repo | Engine terms | Keep; harden runtime profile (G-018) | Rootless where possible, read-only root, cap-drop, seccomp, limits |
| SPDX/CycloneDX SBOM + attestations | Supply-chain traceability | Standardized tooling available | Tool-specific | Required before approved MCP packages or a release profile | Generate, validate, sign, compare to allowlist |

## Version and platform findings (v2 corrections)

- FAISS correction: the v1 line "PyPI metadata says `>=3.10,<3.15`" is imprecise. The 1.16.1 `requires_python` is `>=3.10`; the real 3.15 exclusion is the **published wheel set** (cp310–cp314, no cp315). Do not remove the `<3.15` marker until cp315 wheels exist and pass locally.
- `mcp` 2.4.1 was uploaded 2026-12-23 (not merely "current"); it pairs with the 2026-07-28 protocol documentation already referenced.
- lxml: any future use must pin ≥ 6.1.0 because of CVE-2026-41066 (XXE in the default configuration of `iterparse()`/`ETCompatXMLParser`).
- Core Python 3.12–3.15 CI remains green on PR #10 and PR #12; `Dockerfile`/`.python-version` target 3.15 while optional extras intentionally exclude it (G-028).
- Pin the container base-image digest and lock build dependencies for release reproducibility (G-019).

## Why no engine is selected

The E0 set is not frozen. Current FTS5 is a baseline implementation, not a proven winner. No Tantivy/Lucene migration, model addition, vector ANN selection, fusion-weight tuning or reranker adoption happens before the agreed evaluation and data-integrity gates. The existing adapters are retained as research foundations, not accepted product behavior.

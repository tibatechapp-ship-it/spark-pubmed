# SPARK — Current Architecture

> **[Superseded — 2026-12-27]** هذه النسخة (v2) تجاوزها التدقيق v3 المُنفَّذ: الانسحاب الحالي في `docs/audit-v3/` وحالة التنفيذ في `docs/audit-v3/IMPLEMENTATION_STATUS.md`. تُترك هنا للسجل التاريخي فقط.

**Snapshot:** 2026-12-26 (v2 refresh)  
**Base:** `main@05bd25bff5eca04b033430ddc273b4a5e6ad3e36` — the diagram below reflects `main`, not open PRs.

## Current flow (as on `main`)

```mermaid
flowchart TD
  A["PubMed baseline/update XML or GZIP"] --> B["ElementTree iterparse"]
  B --> C["Normalize selected article fields"]
  C --> D["Per-file SQLite transaction"]
  D --> E["docs table"]
  D --> F["FTS5 table"]
  G["Staged MeSH XML"] --> H["DescriptorRecord parser"]
  H --> I["mesh_terms table"]
  E --> J["FTS5 BM25 search"]
  F --> J
  I --> K["Exact MeSH term expansion"]
  K --> J
  L["NCBI E-utilities"] --> M["Metadata-only esearch + esummary"]
  N["Local model path"] --> O["Sentence Transformers encode adapter"]
  O --> P["FAISS IndexFlatIP cosine adapter"]
  Q["Candidate rankings"] --> R["Weighted RRF helper + trace"]
  S["Local Cross-Encoder model"] --> T["Bounded rerank adapter"]
  E --> U["SHA-256 record verification"]
  U --> V["Exact abstract quote offsets"]
  W["MCP official registry"] --> X["Metadata-only registry discovery"]
  Y["Input/model files + config"] --> Z["Run Capsule manifest + file hash verifier"]
  AA["Rankings + qrels JSON"] --> AB["MRR@10 / pooled Recall@100"]
  AC["CLI"] --> J
  AC --> L
  AC --> X
  AC --> U
  AC --> AB
  AC --> Z
```

## Implemented boundaries

| Layer | Current implementation (`main`) | Boundary/limitation |
|---|---|---|
| CLI/runtime | `spark`, `python -m spark`; 8 subcommands | CLI only; no application server API |
| Intake | `src/spark/ingest.py` | Handles `PubmedArticle` only; no delete/update coordinator |
| Storage | SQLite `docs` + FTS5 | No schema migration/version manager; no WAL/`busy_timeout` profile |
| Retrieval | `src/spark/retrieval.py` | FTS5 BM25 only in primary CLI search; quoted query builder |
| Concepts | `src/spark/mesh.py` | Descriptor terms/tree numbers; exact term lookup; raw fallback leak on unmatched terms |
| Semantic | `src/spark/semantic.py` | Model encoder function only; per-call model load |
| Vector | `src/spark/vector_index.py` | Exact FAISS index; separate ID sidecar write |
| Fusion | `src/spark/retrieval.py` | RRF helper, not a channel orchestrator |
| Rerank | `src/spark/rerank.py` | Separate bounded CPU adapter; per-call model load |
| Evidence | `src/spark/provenance.py` | Normalized-record hash and exact abstract substring only |
| Bridge | `src/spark/mcp_registry.py` | Registry metadata only; no server execution; post-redirect URL check |
| Fetch | `src/spark/fetch.py` | Bounded E-utilities metadata search; post-redirect URL check |
| Capsule | `src/spark/run_capsule.py` | Hash manifest; accepts escaping paths; not a signature |
| Evaluate | `src/spark/evaluation.py` | MRR@10 and pooled Recall@100; E0 not frozen |

## Changes pending in open PRs (not on `main`)

| PR | Head | Architectural deltas | Status |
|---|---|---|---|
| #10 | `feat/e0-coverage-and-baseline-manifest` @ `4765c9f` | `baseline.py` (pubmed26 artifact identity), `e0_queries.py` (query-set validator + coverage), config additions, CLI wiring | Open, non-draft; CI success |
| #12 | `fix/spark-audit-verified-fixes` @ `4cbcc51` | `DeleteCitation` + `deletion_ledger` in intake; all-empty fail-closed + `deleted` counter; decompression cap; `http_safe.py` (pre-connection origin/redirect/DNS validation) used by fetch and MCP bridge; MeSH expansion quoted fallback; config cross-validation + user-info rejection; evidence `field`/`is_deleted`; capsule path-escape rejection; atomic FAISS sidecar; `checkout@v7` | Open draft; CI success; independently re-verified locally |

## Evidence caveat

The diagram shows code paths and adapters on `main`, not a claim that every box is integrated into one end-to-end workflow. Semantic, vector, RRF and rerank functions are separately callable capabilities. PR #12 removes the delete/network/contract defects listed above but does not add orchestration. Full PubMed baseline ingestion, daily deletion processing, complete MeSH coverage, and retrieval-quality measurement remain unverified.

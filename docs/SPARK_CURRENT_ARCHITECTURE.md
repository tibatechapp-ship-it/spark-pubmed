# SPARK — Current Architecture

**Snapshot:** 2026-12-26  
**Base:** `main@05bd25bff5eca04b033430ddc273b4a5e6ad3e36`

## Current flow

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

| Layer | Current implementation | Boundary/limitation |
|---|---|---|
| CLI/runtime | `spark`, `python -m spark` | CLI only; no application server API |
| Intake | `src/spark/ingest.py` | Handles `PubmedArticle`; no delete/update coordinator |
| Storage | SQLite `docs` + FTS5 | No observed schema migration or snapshot manager |
| Retrieval | `src/spark/retrieval.py` | FTS5 BM25 only in primary CLI search |
| Concepts | `src/spark/mesh.py` | Descriptor terms/tree numbers; exact term lookup |
| Semantic | `src/spark/semantic.py` | Model encoder function only |
| Vector | `src/spark/vector_index.py` | Exact FAISS index; separate ID sidecar |
| Fusion | `src/spark/retrieval.py` | RRF helper, not complete channel orchestrator |
| Rerank | `src/spark/rerank.py` | Separate bounded CPU adapter |
| Evidence | `src/spark/provenance.py` | Normalized-record hash and exact abstract substring |
| Bridge | `src/spark/mcp_registry.py` | Registry metadata only; no server execution |
| Capsule | `src/spark/run_capsule.py` | Hash manifest; not a signature |
| Evaluate | `src/spark/evaluation.py` | MRR@10 and pooled Recall@100; E0 not frozen |

## Evidence caveat

The diagram shows code paths and adapters, not a claim that every box is integrated into one end-to-end workflow. Semantic, vector, RRF and rerank functions are separately callable capabilities. Full PubMed baseline ingestion, daily deletion processing, complete MeSH coverage, and retrieval-quality measurement remain unverified.

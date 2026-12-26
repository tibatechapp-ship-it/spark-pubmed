# SPARK — Current Architecture (main v3)

**Snapshot:** 2026-12-26  
**Main head:** `7e101ea926ee62bd2b7938953a998dce861af336`  
**State:** reflects merged PRs #10–#14; not a diagram of a fully integrated end-to-end product.

## 1. Current flow

```mermaid
flowchart TD
  A["PubMed baseline / update XML + optional MD5"] --> B["source_manifest: SHA-256, filename, release, sequence"]
  B --> C["update_coordinator API"]
  C --> D["iter_pubmed_events / ElementTree + gzip"]
  D --> E["SQLite staging snapshot"]
  E --> F["ingest_journal + deletion_ledger"]
  E --> G["integrity.validate_snapshot"]
  G --> H["SnapshotStore generation + atomic current pointer"]
  H --> I["SQLite docs + FTS5"]
  I --> J["CLI spark search"]
  I --> K["verify_evidence: record hash + exact title/abstract quote"]
  L["CLI spark ingest"] --> M["legacy ingest_file path"]
  M --> I
  N["MeSH XML"] --> O["DescriptorRecord-only mesh_terms"]
  O --> J
  P["NCBI E-utilities"] --> Q["metadata-only esearch + esummary"]
  R["Local Sentence Transformers model"] --> S["semantic encoder adapter"]
  S --> T["optional FAISS exact cosine index"]
  U["Candidate ranking lists"] --> V["weighted RRF / explain_fusion helpers"]
  W["Local Cross-Encoder model"] --> X["bounded rerank adapter"]
  Y["Official MCP registry"] --> Z["metadata-only registry discovery"]
  AA["rankings + judgments / TREC qrels"] --> AB["evaluation + TREC harness"]
  AC["source/model/config files"] --> AD["Run Capsule manifest"]
```

**Important:** the upper coordinator path is present as a library API, but the normal CLI ingestion path still routes to `ingest_file`. The coordinator is not the default operational path.

## 2. Implemented boundaries

| Layer | Files | Current behavior | Limitation |
|---|---|---|---|
| Package/CLI | `__init__.py`, `__main__.py`, `cli.py` | Python package, `spark` and `python -m spark` | No coordinator/snapshot commands; CLI ingest uses legacy per-file importer |
| Source identity | `source_manifest.py` | Filename/release/sequence, SHA-256, optional NLM MD5 sidecar | Hash is not bound to the exact bytes later parsed; missing/malformed sidecar is not always a hard rejection |
| Ordered ingest | `update_coordinator.py` | Plan, stale/gap/replay decisions, Add/Revise/Delete, staged import | Not CLI-wired; zero-accepted-record guard incomplete; invalid records can be skipped without reconciliation |
| Journal | `ingest_journal.py` | Per-run/per-file state inside SQLite snapshot | Rejected/no-op decisions are returned to caller; not a durable external audit stream |
| Snapshot | `snapshot_manager.py` | Staging, generation directories, atomic pointer, rollback, POSIX flock | Rollback not locked/revalidated; promotion crash matrix not tested |
| Integrity | `integrity.py` | SQLite/FTS/journal checks, expected count, 25-record hash sample | FTS alignment is not a full one-to-one check; sample is not whole-corpus verification |
| Legacy ingest | `ingest.py` | Streaming XML/GZIP, per-file transaction, DeleteCitation tombstones | No corpus-wide ordering/snapshot activation through CLI |
| Lexical | `retrieval.py` | SQLite FTS5 BM25, bounded quoted query, stable tie-break | Implicit AND token semantics; no field boosts or query parser |
| MeSH | `mesh.py` | Descriptor names, synonyms, tree numbers, exact expansion | No qualifiers/SCR, release manifest, delta/retirement lifecycle |
| Semantic | `semantic.py` | Local Sentence Transformers encoding | Model loads per call; no model lifecycle/index integration |
| Vector | `vector_index.py` | FAISS Flat cosine, immutable generation manifest | No corpus snapshot binding or incremental vector deletion/rebuild orchestration |
| Fusion | `retrieval.py` | RRF and explainable contribution helpers | No common channel protocol or search orchestration |
| Rerank | `rerank.py` | Bounded local CPU Cross-Encoder | Model loads per call; output is positional text, not stable PMID-linked candidate objects |
| Evidence | `provenance.py` | Normalized record hash, exact substring and Unicode code-point offsets | No original artifact byte lineage, parser/normalization version, or scientific-support assessment |
| External search | `fetch.py` | Bounded metadata-only PubMed API | Network acquisition only; no offline corpus import |
| MCP discovery | `mcp_registry.py` | Official registry metadata, bounded pagination, no execution | No server client/host or sandbox execution |
| Evaluation | `evaluation.py`, `eval_harness.py`, `e0_queries.py` | R/N/U metrics, TREC qrels/runfiles, query eligibility/leakage checks | Empty query template; no frozen qrels or independent holdout |
| Capsule | `run_capsule.py` | SHA-256 manifest for files/config/runtime/revision | Hash integrity only; no signing/attestation |
| Runtime | `Dockerfile`, `compose.yaml`, `.github/workflows/ci.yml` | Non-root image, hardened Compose defaults, Python 3.12–3.15 CI | Container test only runs help; base image/action refs not immutable |

## 3. Main state and CI

- Merged: PRs #10, #11, #12, #13 and #14.
- Latest inspected commit: `7e101ea`.
- CI run #278: 7/7 jobs completed successfully.
- Core matrix: 187 tests per Python 3.12–3.15, 5 skips per interpreter.
- FAISS optional job: 3 tests passed on Python 3.14.
- MCP optional job: SDK 2.4.1 installed; its one test skipped because the test imports old SDK symbols.
- Container job: build, Compose config and no-network CLI-help smoke only.

## 4. Architecture interpretation

The current architecture is a set of useful capabilities and two ingestion paths, not yet one coherent lifecycle:

- The legacy importer is what the CLI calls.
- The ordered coordinator is a separate library entry point.
- Search is lexical-only even though semantic/vector/RRF/rerank modules exist.
- Evidence is quote/hash verification, not scientific claim validation.
- MCP is discovery-only, not execution.
- Evaluation tooling is present, but its reference data is not populated.

Do not describe any of these as complete end-to-end features until the relevant CLI/API integration and acceptance evidence exist.

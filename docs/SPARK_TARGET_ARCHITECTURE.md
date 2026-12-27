# SPARK — Target Architecture (v3)

**Decision state:** target design; no engine or model replacement is approved by this document.  
**Main reviewed:** `7e101ea926ee62bd2b7938953a998dce861af336`  
**Governing sequence:** data integrity → frozen evaluation → full corpus baseline → engine comparison → hybrid/model adoption.

## 1. Target flow

```mermaid
flowchart TD
  subgraph Source["Official source and release layer"]
    P["PubMed baseline + numbered update XML"]
    D["Release-matched PubMed DTD"]
    M["MeSH annual descriptor/qualifier + daily SCR/RDF"]
  end
  subgraph Intake["SPARK Intake"]
    A["Bounded acquisition / immutable raw artifacts"]
    B["Manifest: release, sequence, bytes, checksums, DTD"]
    C["Streaming parser + typed validation"]
    Q["Quarantine + explicit rejection ledger"]
    U["Ordered Add / Revise / Delete coordinator"]
  end
  subgraph Store["Versioned data plane"]
    R["Canonical record store"]
    J["Append-only ingestion journal"]
    S["Staged corpus snapshot"]
    G["Validation + reconciliation gate"]
    V["Atomic active-generation pointer / rollback"]
    L["SQLite FTS5 lexical index"]
    X["Optional exact/ANN vector index"]
    T["Versioned MeSH snapshot"]
  end
  subgraph Search["Retrieval orchestration"]
    N["Query normalization + filters + query plan"]
    Bm["BM25 channel"]
    Dn["Biomedical dense channel"]
    Cn["Candidate accounting + PMID dedupe"]
    F["RRF with per-channel contribution trace"]
    Ce["Optional bounded Cross-Encoder"]
    O["Stable ranked results"]
  end
  subgraph Trust["Evidence and evaluation"]
    E["Source-linked evidence resolver"]
    H["Exact field/span/hash verification"]
    E0["Frozen E0 queries + qrels + holdout"]
    Mx["MRR / Recall / nDCG / P@k / Judged@k"]
    Cp["Run manifest + hashes + optional signed attestation"]
  end
  subgraph Runtime["Runtime and operations"]
    Cli["CLI + Python library API"]
    Mcp["Optional approved MCP tools"]
    Box["Isolated OCI worker; network off by default"]
    Obs["Structured logs, metrics, traces, resource telemetry"]
  end
  P --> A
  D --> C
  M --> A
  A --> B
  A --> R
  A --> C
  C --> R
  C --> Q
  R --> U
  U --> J
  U --> S
  S --> G
  G --> V
  V --> L
  V --> X
  M --> T
  N --> Bm
  N --> Dn
  L --> Bm
  X --> Dn
  Bm --> Cn
  Dn --> Cn
  Cn --> F
  F --> Ce
  Ce --> O
  O --> E
  R --> E
  A --> E
  E --> H
  O --> Mx
  E0 --> Mx
  O --> Cp
  Cli --> N
  Cli --> E
  Cli --> Mx
  Mcp --> Cli
  Mcp --> Box
  Box --> Obs
  Intake --> Obs
  Search --> Obs
```

## 2. Required contracts

### 2.1 Source and ingestion

1. Raw source files are immutable and content-addressed. Record official URL, release, filename, sequence, retrieval time, byte size, published checksum, local SHA-256 and DTD identity.
2. Hash the exact bytes consumed by the parser. Do not hash a mutable path and later reopen it without verification.
3. Baseline is a complete snapshot. Daily updates are applied in official numerical order; additions/revisions upsert; DeleteCitation removes from canonical and every derived index.
4. Every source event must reconcile to accepted, rejected, skipped-empty or deleted counters. No silent parser drop.
5. Replay is idempotent. A duplicate is a recorded no-op; stale or gapped files fail before promotion.
6. Build in a staging generation. Run full structural, record-count, identifier, FTS and source-checksum validation. Promote one pointer only after every gate passes.
7. Preserve the last known-good generation. Rollback is locked, validates the target, and is itself journaled.

### 2.2 Canonical data and indexes

- Keep canonical PubMed records and source provenance separate from derived FTS/vector indexes.
- Version the database schema and provide forward migration, backup and restore tests.
- SQLite/FTS5 remains the baseline until E0/E1 measurements justify another engine.
- Bind every lexical/vector index generation to a corpus snapshot ID and model/analyzer manifest.
- Delete and reinstate operations must propagate consistently to FTS, vector IDs and evidence state.

### 2.3 Retrieval contract

Each retrieval channel returns a typed object with query ID, channel name/version, corpus generation, candidate PMID, rank, raw score, elapsed time, truncation state and warnings.

1. Run BM25 and optional dense retrieval against the same corpus generation.
2. Deduplicate by canonical PMID while retaining each channel's rank and score.
3. Fuse with RRF; record the constant, weights and per-channel contribution.
4. Rerank only a bounded candidate set; record model/tokenizer hashes, device, batch size and resource profile.
5. Return stable results with explicit evidence links and no claim that ranking implies scientific support.

### 2.4 Evidence contract

Every evidence item should resolve to PMID, source release, source artifact hash, field, parser/normalization version, exact offset unit, quote hash and verification state. Quote occurrence, record integrity and scientific claim support remain separate concepts.

### 2.5 MeSH lifecycle

Use the official release-matched XML/DTD and RDF. Descriptors and qualifiers follow the annual production cycle; SCR/RDF updates are daily on business days. Preserve tree relationships, retired/replaced concepts, release identity, delta replay and rollback. See the NLM download guidance: https://www.nlm.nih.gov/databases/download/mesh.html.

### 2.6 MCP and runtime

- Registry discovery, artifact acquisition, approval and execution are separate states.
- Expose only reviewed SPARK operations; do not execute a package because registry metadata exists.
- Use strict schemas, allowlists, cancellation, bounded outputs and audit records.
- Run any approved server in a non-root/rootless OCI worker, read-only root, dropped capabilities, no-new-privileges, seccomp, no Docker socket, no host mounts, no network by default, and CPU/RAM/PID/time/output limits.
- Offline means the complete workload works without hidden model/package/network fallback, not merely that `--help` works.

## 3. Technology posture and alternatives

| Area | Keep / evaluate | Decision rule |
|---|---|---|
| Parser | ElementTree + gzip; lxml only if DTD/validation needs prove it | Compare correctness, memory, DTD handling and security; if lxml is used, require a fixed release and disabled entity resolution |
| Operational store | SQLite + FTS5 | Keep as reference until full corpus and concurrency measurements justify migration |
| Lexical alternative | Tantivy 0.27.0; Apache Lucene 10.6.1 | Same corpus/analyzer/query/qrels/hardware; compare relevance, update/delete, latency, build, RAM and disk |
| Biomedical dense | MedCPT query/article encoders | Local-only model revision and tokenizer hashes; compare against BM25 on frozen E0 |
| Vector | FAISS Flat exact baseline | ANN only when exact baseline proves resource limits; compare recall/latency/memory |
| Fusion | Existing weighted RRF | Keep method; tune only on development data, not frozen holdout |
| Rerank | MedCPT Cross-Encoder via Sentence Transformers | Adopt only if nDCG/MRR gain exceeds latency/RAM cost |
| Evaluation | SPARK E0/TREC harness + ir-measures cross-check | Hand-computed fixtures and independent metric parity |
| Analytical data | Arrow/Parquet + DuckDB | Analytics/export only; do not replace operational record store without evidence |
| Observability | Structured standard-library events first; OpenTelemetry later | Add only after stable stage metrics and offline exporter tests exist |
| MCP | SDK v2 optional | Fix SDK v2 test and threat model before any server execution |

## 4. Explicit non-goals for the first trusted PubMed release

No distributed search cluster, mandatory GPU, automatic third-party server execution, cloud dependency, PMC full-text expansion, or clinical recommendation generation. These are separate decisions after the core record retrieval lifecycle is trusted.

## 5. Current-to-target deltas

| Target | Current state | Required work |
|---|---|---|
| Immutable source | Hash mutable source path, then reopen | Content-addressed staging and consumed-byte digest |
| Ordered ingest | Coordinator API exists, CLI uses legacy importer | CLI integration, zero-accepted guard, reconciliation and migration |
| Atomic snapshot | Generation/pointer mechanism exists | Crash-point tests, locked rollback, revalidation |
| Integrity | Count/orphan checks + 25-record hash sample | One-to-one FTS and full release verification |
| MeSH | Descriptor-only table | Qualifier/SCR/release/delta lifecycle |
| Hybrid retrieval | Independent adapters/helpers | Typed channels, candidate merge, RRF, rerank integration |
| Evidence | Record hash and text offsets | Original artifact lineage and transformation-aware spans |
| E0 | Empty template + validator | 50 queries, dual judgments, adjudication, freeze and holdout |
| MCP | Metadata discovery | SDK v2 protocol test, reviewed server contract and sandbox |
| Runtime | CLI-help container smoke | Full offline ingestion/search/evidence workload |
| Operations | Minimal logs | Metrics, traces, run IDs and resource telemetry |

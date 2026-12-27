# SPARK — Target Architecture

> **[Superseded — 2026-12-27]** هذه النسخة (v2) تجاوزها التدقيق v3 المُنفَّذ: الانسحاب الحالي في `docs/audit-v3/` وحالة التنفيذ في `docs/audit-v3/IMPLEMENTATION_STATUS.md`. تُترك هنا للسجل التاريخي فقط.

**Decision state:** target proposal; no engine/model adoption authorized by this document.  
**Governing rule:** repair data correctness, freeze evaluation and prove compatibility before selecting or tuning retrieval engines.

## Target flow

```mermaid
flowchart TD
  subgraph Sources["Source and release layer"]
    P["PubMed baseline + ordered daily updates"]
    DTD["Version-matched PubMed DTD"]
    M["MeSH annual XML/RDF + daily SCR"]
    EXT["Optional approved metadata sources"]
  end
  subgraph Intake["SPARK Intake"]
    DL["Bounded staged acquisition + checksum"]
    MAN["Immutable release manifest"]
    PARSE["Streaming parser + DTD/record validation"]
    DELTA["Ordered idempotent upsert/delete log"]
    QUAR["Quarantine + rejection report"]
  end
  subgraph Data["Versioned data plane"]
    RAW["Immutable source artifacts"]
    CANON["Canonical PMID/PMCID/DOI record store"]
    SNAP["Atomic corpus snapshot + checkpoints"]
    MESH["Versioned MeSH descriptors/qualifiers/SCR graph"]
    LEX["Lexical index adapter"]
    VEC["Vector index adapter + model manifest"]
  end
  subgraph Search["Retrieval orchestration"]
    QUERY["Query normalization + filters + query plan"]
    LEXQ["Lexical BM25 channel"]
    DENSE["Dense biomedical retrieval channel"]
    MERGE["PMID dedupe + candidate accounting"]
    FUSION["RRF fusion + channel trace"]
    RERANK["Optional bounded Cross-Encoder"]
    RESULTS["Stable ranked results"]
  end
  subgraph Trust["Evidence and evaluation"]
    EVID["Evidence resolver: source version + field/span + hash"]
    CITE["Citation identity and source/license metadata"]
    E0["Frozen qrels + independent holdout"]
    METRICS["MRR, Recall, nDCG, Precision, judged coverage"]
    CAPS["Signed/attested run manifest + artifacts"]
  end
  subgraph Runtime["Runtime and operations"]
    CLI["Python CLI / library API"]
    MCP["Optional SPARK MCP server: explicit tools only"]
    SANDBOX["Isolated OCI worker; no network by default"]
    OBS["Structured logs, metrics, traces, resource telemetry"]
  end
  P --> DL
  DTD --> PARSE
  M --> DL
  EXT --> DL
  DL --> RAW
  DL --> MAN
  RAW --> PARSE
  PARSE --> CANON
  PARSE --> QUAR
  CANON --> DELTA
  DELTA --> SNAP
  MAN --> SNAP
  SNAP --> LEX
  SNAP --> VEC
  DL --> MESH
  QUERY --> LEXQ
  QUERY --> DENSE
  LEX --> LEXQ
  VEC --> DENSE
  LEXQ --> MERGE
  DENSE --> MERGE
  MERGE --> FUSION
  FUSION --> RERANK
  RERANK --> RESULTS
  RESULTS --> EVID
  CANON --> EVID
  RAW --> EVID
  EVID --> CITE
  RESULTS --> METRICS
  E0 --> METRICS
  CAPS --> METRICS
  CLI --> QUERY
  CLI --> EVID
  CLI --> METRICS
  MCP --> CLI
  MCP --> SANDBOX
  SANDBOX --> OBS
  Intake --> OBS
  Search --> OBS
```

## Target component contracts

1. **Source artifacts are immutable.** Store exact source URL, release, retrieval time, byte size, published checksum, local SHA-256, DTD version and acquisition status.
2. **Ingestion is replayable.** Baseline is a complete snapshot; updates are applied in numeric/source order. New/revised citations upsert; delete records remove by stable identifier. Every update batch is idempotent and checkpointed.
3. **Promotion is atomic.** Build a new corpus/index snapshot in staging; verify counts, checksums, duplicate policy and index integrity; promote only after acceptance. A failed run never replaces the last good snapshot.
4. **Canonical records preserve source truth.** Store raw identifiers and normalized identifiers separately. Preserve provenance for every normalized field and every transformation.
5. **MeSH is independently versioned.** Descriptors, qualifiers, SCRs, tree relationships and daily changes have release manifests and rollback.
6. **Retrieval channels share a typed contract.** Each channel returns stable PMID, rank, raw score, channel/version, elapsed time and warnings. Candidate counts and truncation are explicit.
7. **Fusion is explainable.** Deduplicate by canonical PMID; preserve per-channel rank and contribution; keep RRF weights and constants in the run manifest.
8. **Reranking is bounded and optional.** It may only rerank a capped candidate set; local model revision, tokenizer, device, batch size and resource profile are recorded.
9. **Evidence is source-linked.** Return the source release/artifact, PMID, field, normalized-text version, exact offsets, quote hash and verification state. Never equate string occurrence with scientific support.
10. **MCP is a thin permission boundary.** Expose only approved SPARK operations. Discovery, acquisition and execution are separate states. Server processes run in isolated OCI workers with explicit allowlists, bounded schemas, no network by default and audited outputs.
11. **Runtime is offline-first.** All data/model artifacts are staged and hashed before execution. Network-denied runs must not silently download or fall back.
12. **Observability is built in.** Record ingestion counts/rejections, query latency by stage, index build metrics, model load time, memory/CPU, failures and run identity.

## Proposed technology posture

- Keep Python as the SPARK-owned integration and orchestration language.
- Keep SQLite/FTS5 as the reproducible baseline until E0 and scale measurements justify another lexical engine.
- Evaluate Tantivy and Lucene as alternatives behind the same adapter; do not select by feature list.
- Evaluate MedCPT query/article encoders and Cross-Encoder as biomedical candidates after E0; model weights remain local, immutable and license-reviewed.
- Keep FAISS Flat as an exact vector reference. Compare HNSW/IVF only against measured recall/latency/memory.
- Use official MeSH XML/RDF releases and daily SCR data; no unlicensed vocabulary import.
- Use `ir-measures` as an independent metric cross-check, not as a replacement for the frozen SPARK protocol.
- Consider Arrow/Parquet and DuckDB for immutable analytical snapshots and benchmark processing, not as a premature replacement for the operational record store.
- Add OpenTelemetry API/SDK only when stage-level metrics/traces are defined and can run without an external service.
- Keep MCP SDK optional; the registry lookup itself does not authorize server execution.

## Explicitly deferred

No distributed search service, mandatory GPU, cloud dependency, automatic third-party MCP execution, generated clinical recommendations, or full-text ingestion is required for the first trusted PubMed record-retrieval release.

## v2 alignment: target nodes versus current state

| Target node | State on `main` | Delivered by open PRs | Owning stage |
|---|---|---|---|
| `DELTA` (ordered idempotent upsert/delete) | Per-file upsert only; no delete handling | PR #12 adds delete + tombstone ledger per file | Stage 1 (ordered coordinator still missing) |
| `SNAP` (atomic snapshot + checkpoints) | Absent | Not delivered | Stage 1 |
| `RAW`/`MAN` (immutable artifacts + release manifest) | Absent for corpus; PR #10 adds pubmed26 baseline identity manifest (unmerged) | PR #10 (partial) | Stage 1/3 |
| `MESH` versioned graph | Descriptor-only, unversioned | Not delivered | Stage 6 |
| `LEXQ` lexical channel | Implemented | — | Keep |
| `VEC`/`DENSE` channels | Adapters only, not wired | Not delivered | Stage 5 |
| `MERGE`/`FUSION`/`RERANK` orchestration | Helper functions only | Not delivered | Stage 5 (post-E0) |
| `EVID` source-linked evidence | Normalized hash + abstract offsets | PR #12 adds field selector + deletion status | Stage 6 (source-artifact lineage) |
| `E0` frozen qrels | Empty templates; validator in PR #10 | PR #10 (tooling only) | Stage 2 |
| `MCP`/`SANDBOX` | Metadata discovery only; post-redirect URL check | PR #12 moves to pre-connection origin/hop/DNS validation | Stage 7 (server, sandbox, egress) |
| `OBS` observability | Absent | Not delivered | Stage 7/8 |
| `CAPS` signed capsule | Hash-only; PR #12 rejects escaping paths by default | PR #12 (hardening only) | Stage 8 (attestation) |


# SPARK — Gap and Risk Register (v3)

**Snapshot:** 2026-12-26  
**Reviewed main:** `7e101ea926ee62bd2b7938953a998dce861af336`  
**Status legend:** OPEN = present on current main; PARTIAL = useful implementation exists but acceptance is incomplete; UNVERIFIED = no sufficient execution evidence. A merged PR does not by itself close a risk.

| ID | Priority | Status | Finding / affected files | Evidence and impact | Required remediation | Verification gate |
|---|---|---|---|---|---|---|
| G-032 | P0 | OPEN | Coordinator can promote an all-empty file; `src/spark/update_coordinator.py` | `update_coordinator.py#L252-L288`: `events` increments before empty-record filtering; the final guard checks `events == 0`. `tests/test_update_coordinator.py` has no all-empty case | Fail closed when accepted upserts and deletions are both zero | All-empty, mixed-valid, delete-only and malformed-only tests; active generation unchanged on reject |
| G-033 | P0 | OPEN | Invalid PubMed articles can be omitted without a rejection ledger; `iter_pubmed_events` / `_record` | Iterator yields only when `_record` returns non-None; mixed files can continue without source-event reconciliation | Count every source event and persist a rejection reason for each invalid record | Fixture with valid + invalid article; parsed = accepted + rejected + skipped + deleted |
| G-034 | P1 | OPEN | Source hash not bound to parsed bytes; `source_manifest.py`, `update_coordinator.py` | `source_manifest.py#L197-L228` hashes/stats the path; `update_coordinator.py#L252-L253` later reopens that path for parsing | Immutable content-addressed staging or digest the exact consumed stream | Replace file between manifest and parse; import must reject or digest must match consumed bytes |
| G-035 | P1 | OPEN | Ordered coordinator not exposed by supported CLI; `cli.py` | `cli.py#L147-L149` dispatches `spark ingest` to legacy `ingest_file`; no coordinator call in this dispatch | Add explicit coordinated ingest/status/verify/rollback/migrate interface | CLI E2E against temporary store; assert generation, journal, counts and active pointer |
| G-036 | P1 | UNVERIFIED | Snapshot promotion crash recovery not proven; `snapshot_manager.py`, `test_update_coordinator.py` | `snapshot_manager.py#L118-L132` rollback has no lock acquisition; `#L160-L168` defines a separate lock. Tests at `test_update_coordinator.py#L184` and `#L221` cover mid-file interruption and manual rollback, not promotion crash injection | Fault-inject every filesystem publication checkpoint; lock and validate rollback | Kill/restart matrix at staging rename, pointer temp, pointer replace, fsync and cleanup |
| G-037 | P1 | OPEN | FTS alignment gate can miss same-count duplicate/missing PMID pair; `integrity.py` | `integrity.py#L100-L108` checks equal counts and FTS orphans only; no uniqueness or reverse anti-join | Validate one-to-one PMID set equality and uniqueness | Tamper same-count duplicate/missing fixture; gate must fail |
| G-038 | P1 | PARTIAL | Record integrity gate hashes only first 25 sorted PMIDs; `integrity.py` | `integrity.py#L52-L66` defaults to a hash sample; `#L127-L135` uses `ORDER BY pmid LIMIT ?` | Full verification at release promotion; retain sampling only as routine health check | Mutate a record outside first 25; release gate must fail |
| G-039 | P1 | OPEN | MCP protocol CI test skips after SDK v2 install; `tests/test_mcp_sdk_optional.py`, `ci.yml` | Run #278 installs mcp 2.4.1 then test is skipped; test imports v1-style symbols | Use v2 `Client(MCPServer)` in-process API; fail job if skipped | CI log must show 1+ executed tests, not skipped |
| G-040 | P1 | OPEN | E0 data is not populated/frozen; `docs/e0/queries.template.csv` | Template contains header only; no judgments or adjudication evidence | Complete 50-query protocol, dual judgments, adjudication, pool and immutable freeze | Validator + human approvals + SHA-256 freeze manifest + separate holdout |
| G-041 | P1 | OPEN | MeSH scope and lifecycle incomplete; `mesh.py` | DescriptorRecord-only, one unversioned table | Add qualifier/SCR and release/delta snapshots | Coverage by class, idempotent daily replay, retirement and rollback tests |
| G-042 | P1 | OPEN | Hybrid search not integrated; `cli.py#L147-L149`, `retrieval.py`, `semantic.py`, `vector_index.py`, `rerank.py` | CLI search is lexical; other modules are adapters/helpers | Typed channel contract and orchestrator, after E0/E1 | End-to-end lexical+dense+RRF+rerank trace with ablations |
| G-043 | P1 | UNVERIFIED | Full PubMed baseline/update import not performed | No full artifact set, reconciliation report or corpus manifest in current evidence | Run complete source acquisition/import on controlled hardware | All artifacts verified; event counts reconcile; repeatable offline snapshot |
| G-044 | P1 | UNVERIFIED | Scientific retrieval quality is unknown | No frozen qrels, holdout, or end-to-end hybrid run | Freeze E0 then run lexical baseline and channel ablations | Per-query and aggregate metrics with judged coverage and immutable artifacts |
| G-045 | P1 | UNVERIFIED | Offline full-workload operation not proven; `Dockerfile`, `compose.yaml`, `ci.yml` | CI runs only `--help` with network disabled | Execute ingest/search/evidence/update/rollback inside hardened offline container | Full E2E passes with network none, read-only root, limits and local models |
| G-046 | P1 | PARTIAL | Evidence lacks original source-artifact lineage; `provenance.py` | Normalized record hash and exact quote offsets exist, but no source archive/DTD/parser lineage | Add artifact hash, release, field, transformation version and offset unit | Tamper/source-missing/Unicode roundtrip tests |
| G-047 | P1 | OPEN | Semantic adapter has no CI job or compatibility matrix | Optional vector job exists; no semantic model contract job | Add mocked API contract plus local tiny model smoke on supported Python profiles | Semantic job runs and is not skipped; offline model load verified |
| G-048 | P1 | OPEN | Baseline and update acceptance does not prove DTD conformance | Parser uses ElementTree; no release-matched DTD validation | Validate against pinned official DTD or document a safe schema alternative | Version-matched valid/invalid DTD fixtures and full corpus report |
| G-049 | P2 | OPEN | No schema migration framework/WAL policy | `initialize_database` creates tables; no migration chain or concurrency profile | Versioned migrations, WAL/busy_timeout policy, backup/restore | Upgrade from every supported schema; concurrent read/write and recovery tests |
| G-050 | P2 | OPEN | RRF helper accepts rankings but no run-level provenance schema | No typed channel output or persisted fusion run | Version channel/result/run schemas and record weights, ranks and latencies | JSON schema roundtrip and deterministic replay |
| G-051 | P2 | OPEN | Per-call model loading wastes latency/resources | `semantic.py`, `rerank.py` instantiate model per call | Add explicit model lifecycle/cache with memory limits and unload behavior | Repeated-call latency/RSS and concurrency tests |
| G-052 | P2 | OPEN | Dependency graph and build inputs not hash-locked | Optional top-level pins only; build tools and transitive graph float | Profile lockfiles with hashes; wheelhouse and SBOM | Clean-room offline rebuild with matching artifact hashes |
| G-053 | P2 | OPEN | Mutable Docker base tags and action version tags | `python:3.15-slim`, `actions/checkout@v7`, etc. | Pin OCI digests and action commit SHAs | Automated update policy + provenance verification |
| G-054 | P2 | OPEN | Container test does not exercise data paths or resource limits | `--help` smoke only | Full offline workload with read-only root, tmpfs, limits and bind mounts | Integration job with test corpus and output artifacts |
| G-055 | P2 | OPEN | No stable observability contract | Minimal CLI output; no stage metrics/traces | Structured ingestion/search events and local OpenTelemetry option | Metrics include throughput, stage latency, errors, resource use and run ID |
| G-056 | P2 | OPEN | MeSH and corpus snapshots are not linked to search run identity | Query output does not expose MeSH release or corpus generation | Bind each run to corpus, index and MeSH release IDs | Reproduce a query against archived snapshot IDs |
| G-057 | P2 | OPEN | Query semantics are narrow | FTS builder quotes whitespace tokens and joins with implicit AND | Add domain fixtures and compare field weighting/phrase handling after E0 | Frozen E0 improvement without regression |
| G-058 | P3 | DEFERRED | PMC full text and other sources not integrated | Scope intentionally PubMed metadata-first | Revisit only after rights, E1 and resource gates | Source/license matrix and independent evaluation |
| G-059 | P3 | DEFERRED | Distributed search not justified | No measured single-node limit | Keep local-first; revisit after E1 capacity data | Demonstrated bottleneck and migration cost/benefit |

## Risk priority interpretation

- **P0:** do not promote or trust an ingestion release until G-032 and G-033 are closed.
- **P1:** prevents a defensible benchmark or release even when unit tests pass.
- **P2:** needed for reliable operation, reproducibility and scale.
- **P3:** intentionally deferred scope, not a current defect.

## Evidence references

- Main: https://github.com/tibatechapp-ship-it/spark-pubmed
- PR #12: https://github.com/tibatechapp-ship-it/spark-pubmed/pull/12
- PR #14: https://github.com/tibatechapp-ship-it/spark-pubmed/pull/14
- CI run #278: https://github.com/tibatechapp-ship-it/spark-pubmed/actions/runs/51965338685
- Current source paths are identified in each finding; exact line-level evidence is maintained in the audit branch review notes and the corresponding source files.

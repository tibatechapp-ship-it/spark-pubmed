# SPARK — Comprehensive Engineering Audit (v3)

**Audit snapshot:** 2026-12-26  
**Audited repository:** `tibatechapp-ship-it/spark-pubmed`  
**Audited main head:** `7e101ea926ee62bd2b7938953a998dce861af336`  
**Current CI:** run #278 / `51965338685`, completed successfully (7/7 jobs)  
**Audit branch:** documentation-only; no application source, tests, dependencies, datasets, or runtime configuration changed.

## 1. Executive assessment

SPARK has advanced from a small lexical prototype into a credible Python retrieval foundation. The repository now contains bounded PubMed XML ingestion, per-file deletion tombstones, a release-aware source manifest, an ordered update coordinator, staged SQLite snapshots, a validation gate, exact FAISS persistence generations, origin-pinned metadata HTTP, query-set validation, a TREC-style evaluation harness, and a reproducibility capsule.

That progress is real, but the project is **not yet a validated full-corpus retrieval product**. The most important distinction is between code presence and operational integration:

- The ordered coordinator is merged and importable as a Python API, but the normal `spark ingest` CLI still calls the legacy `ingest_file` path.
- The coordinator's current code path can promote a file whose parsed article events all have empty title and abstract; its check rejects zero events, not zero accepted records.
- The manifest hashes a source path before the coordinator later reopens that path; there is no second digest check or immutable staged copy binding the bytes parsed to the bytes hashed.
- E0 templates and tooling exist, but the actual 50-query benchmark, dual judgments, adjudication, and freeze are absent.
- Dense retrieval, RRF, and reranking are adapters/helpers, not one end-to-end search path.
- MeSH ingestion remains descriptor-only and is not release-versioned.
- The MCP CI job installs SDK v2.4.1 but skips its only test because the test imports pre-v2 API symbols.
- Full PubMed corpus import, production-scale performance, complete offline workload, and scientific retrieval quality remain unverified.

**Readiness conclusion:** engineering prototype / retrieval core foundation. Not production-ready and not benchmark-validated.

## 2. Live repository state

### 2.1 Branch, PR, and commit state

The latest commit returned by repository commit search is `7e101ea` (README command documentation). The merged ordered-update work is present on `main`; its PR #14 merge commit is `fb47ecde9b62335e64735c937d7fef9f45cf7c0d`. A follow-up commit `747c935` unified the deletion-tombstone contract between the coordinator and legacy importer.

| PR | Current state | Scope relevant to this audit |
|---|---|---|
| #10 | Merged | E0 coverage reporting, query-set validator, PubMed baseline identity manifest |
| #11 | Merged | Initial comprehensive audit and roadmap documents |
| #12 | Merged | DeleteCitation/tombstones, bounded XML, origin-pinned HTTP, evidence and FAISS hardening |
| #13 | Merged | Audit v2 evidence refresh and gap register |
| #14 | Merged | Ordered source coordinator, journal, staged snapshots, validation gate and tests |

A live search for open pull requests returned none. The repository has additional remote branches; a branch's existence is not evidence that its changes are on `main`.

### 2.2 CI evidence

Run #278 (`51965338685`) completed with 7/7 jobs successful:

- Python 3.12, 3.13, 3.14, and 3.15: **187 tests per interpreter, 5 skips per interpreter**; lint, compileall, sdist and wheel build steps completed.
- Optional FAISS job on Python 3.14: **3 tests passed**.
- Optional MCP SDK job on Python 3.15: dependency installation succeeded, but the only protocol test was **skipped**.
- Container job: image build, Compose validation, and `docker run --network none ... --help` passed.

CI proves the listed checks ran and returned success. It does not prove a full corpus import, end-to-end coordinator CLI flow, semantic adapter compatibility, or a no-network ingestion/search workload.

## 3. Capability-by-capability assessment

| Capability | Actual implementation on main | Assessment |
|---|---|---|
| PubMed XML/GZIP | Streaming ElementTree parsing; decompression cap; normalized PMID/title/abstract/DOI/PMCID/MeSH fields | Useful baseline; no complete DTD validation or source-to-record reconciliation |
| Legacy ingestion | Transactional per-file import, DeleteCitation removal, deletion ledger, explicit reinstate option | Works as a per-file API; remains the CLI's active ingest path |
| Ordered ingestion | Manifest, filename/release/sequence decisions, replay checks, per-file journal, staged snapshot | Merged API; not wired into CLI; important acceptance gaps remain |
| Snapshot management | Generation directories, pointer replacement, retained generations, rollback, POSIX flock | Strong foundation; promotion crash points and concurrent rollback not proven |
| Integrity gate | SQLite integrity, journal state, docs/FTS counts, FTS integrity, expected row count, 25-record hash sample | Partial gate; not a full corpus hash reconciliation |
| Lexical search | SQLite FTS5 BM25, bounded quoted query builder, deterministic PMID tie-break | Implemented baseline; narrow implicit-AND query semantics |
| Fusion | Weighted RRF and per-channel contribution trace helpers | Implemented helper; no channel orchestrator invokes it in normal search |
| Semantic | Local Sentence Transformers encoder adapter | Adapter only; model is loaded per call; no CI semantic job or benchmark result |
| Vector | Exact FAISS cosine index and immutable index/ID generation manifest | Adapter with optional CI tests; no corpus/vector lifecycle integration |
| Rerank | Local bounded CPU Cross-Encoder adapter | Adapter only; model loaded per call; no E2E gain evidence |
| MeSH | Descriptor XML parsing, preferred terms/synonyms, tree numbers, exact expansion | Descriptor subset only; qualifiers, SCR, release lifecycle and rollback absent |
| Evidence | Recomputed normalized-record hash and exact title/abstract substring offsets | Integrity/quote check, not source-artifact provenance or scientific support |
| PubMed API | Bounded metadata-only esearch + esummary over safe HTTPS | Candidate discovery only; not local corpus ingestion or evidence |
| MCP | Official registry metadata discovery only | No MCP server execution; SDK test currently skipped |
| Evaluation | R/N/U evaluation plus TREC qrels/runfile metrics, freeze manifest and E0 validator | Good tooling foundation; no populated/frozen E0 judgments |
| Capsule | Hash manifest for source/model artifacts, config and code revision | Useful integrity record; not a signature or trusted timestamp |
| Docker | Non-root multi-stage image; Compose read-only root, no network, dropped capabilities | Build/smoke only; full offline workload not tested |

## 4. Critical findings

### P0 — Coordinator accepts a zero-accepted-record update

In `src/spark/update_coordinator.py`, `_apply_source_file` increments `events` for every yielded article/delete event. An article with an empty title and abstract increments `skipped_empty` and continues. The final guard checks `events == 0`, not whether the file contains at least one usable upsert or deletion. The staged run can therefore journal and promote a file that contributed no usable record. The existing coordinator test file has no explicit all-empty update test.

**Required:** reject/quarantine a file when it contains parsed events but zero accepted records and zero deletions, unless a separately specified partial-import policy is enabled. Add tests for all-empty, mixed-valid/empty, delete-only, and malformed-only files.

### P0 — Invalid article records can be silently omitted

`iter_pubmed_events` yields an upsert only when `_record(element)` returns a record. An article with missing required identifiers can be skipped without a rejection counter or quarantine record. If other articles in the same file are valid, the file can proceed without a complete source-record reconciliation.

**Required:** expose parsed, accepted, rejected, skipped-empty, and deleted counts; preserve record-level rejection reasons; reconcile all source article/delete events before promotion.

### P1 — Source hash is not bound to the bytes parsed

`build_source_manifest` hashes the source path. `run_ingestion` later reopens the same path through `iter_pubmed_events`. The parsed bytes are not re-hashed or copied into an immutable content-addressed staging area. A file replacement or mutation between these operations can make the journal's SHA-256 describe different bytes from those actually imported.

**Required:** stage/copy the source to a content-addressed immutable file while hashing, or hash the exact byte stream consumed by the parser and verify the final digest before commit.

### P1 — Coordinator is not connected to the user-facing ingestion command

`src/spark/cli.py` imports `ingest_file`; the `ingest` dispatch calls `ingest_file(args.xml_file, args.db, ...)`. It does not call `run_ingestion` or expose a snapshot-store root. Operators can therefore continue using per-file ingestion while assuming ordered release management is active.

**Required:** define explicit CLI commands/options for initialization, baseline/update runs, status, verify, rollback and migration. Keep legacy import clearly labeled and do not silently change an existing database's meaning.

### P1 — Promotion/recovery claims exceed the tests

The coordinator tests cover a simulated mid-file interruption and a manual rollback after a successful update. They do not simulate process termination at each promotion checkpoint (staging-directory rename, pointer temp write, pointer replacement, fsync, generation cleanup). `SnapshotStore.rollback` also does not acquire the store lock or revalidate the target generation before changing the active pointer.

**Required:** add deterministic fault injection at every promotion step, concurrent ingest/rollback tests, and a validation gate before rollback activation.

### P1 — Integrity checks can miss same-count FTS divergence

`_probe_index_alignment` compares document and FTS row counts and checks for FTS rows with no document. It does not independently prove one-to-one PMID correspondence in both directions or that each PMID occurs exactly once in FTS. A same-count duplicate/missing pair can evade those two predicates.

The record-hash check samples only the first 25 PMIDs. It is a spot check, not a complete corpus integrity proof.

**Required:** enforce unique FTS identifiers or compare both anti-joins and grouped counts; provide a full deterministic verification mode for release promotion and a documented sampled mode for routine checks.

### P1 — MCP protocol CI is green while its test is skipped

The workflow installs `mcp==2.4.1`, but `tests/test_mcp_sdk_optional.py` imports `ClientSession`, `FastMCP`, and `create_connected_server_and_client_session`. The installed SDK v2 documentation demonstrates in-memory testing with `Client(MCPServer)`. The CI log records the test as skipped after successful installation.

**Required:** migrate the test to the installed SDK v2 API and make the optional job fail if the SDK is installed but the test is skipped.

### P1 — E0 exists as tooling, not as a benchmark

`docs/e0/queries.template.csv` contains only its header. No frozen 50-query set, independent anchors, dual judgments, adjudication log, pooled candidate set, or approved freeze manifest is present.

**Required:** complete human evaluation protocol and freeze; automated validators cannot replace assessor independence or adjudication.

### P1 — MeSH is incomplete and unversioned

`src/spark/mesh.py` reads `DescriptorRecord` only and writes into one `mesh_terms` table without release identity. Qualifiers, SCR records, daily updates, retirement handling, and atomic replacement are absent.

**Required:** separate release-aware descriptor/qualifier and SCR pipelines, preserve tree relations, apply daily deltas idempotently, and support snapshot rollback.

### P1 — Hybrid retrieval is not an end-to-end capability

`semantic.py`, `vector_index.py`, `rerank.py`, and RRF helpers exist, but `spark search` invokes the FTS5 lexical path. There is no typed common channel contract, candidate accounting, unified query plan, RRF orchestration, or rerank integration.

**Required:** build the orchestrator only after E0 freeze and the E1 lexical baseline; prove each channel's incremental value with ablations.

### P2 — Schema lifecycle and SQLite operational profile are incomplete

The project has no migration runner or documented schema upgrade path. WAL/busy-timeout policy and safe backup/restore behavior are not established. FTS5 duplicates title/abstract/MeSH text rather than using a proven external-content design.

**Required:** add versioned migrations and backup/restore tests; benchmark WAL and external-content FTS5 before changing storage.

### P2 — Supply-chain locks and image identity are incomplete

Top-level optional packages are pinned, but transitive dependency graphs are not hash-locked. Docker base images use mutable tags; GitHub Actions use version tags rather than immutable commit SHAs.

**Required:** profile-specific lockfiles with hashes, digest-pinned base images, SHA-pinned actions, SBOM and build provenance.

### P2 — Runtime and observability are only smoke-tested

Container CI runs `--help` with network disabled. It does not run ingestion, search, evidence verification, model loading, or snapshot promotion under read-only root and resource limits. No stable stage-level metrics/traces contract exists.

**Required:** full offline E2E fixture workload, structured events, local metrics exporter, CPU/RAM/PID/time limits.

## 5. Strongest existing foundations

1. Python-native package boundary and core support matrix for Python 3.12–3.15.
2. Standard-library-first runtime with optional capabilities kept out of the core dependency set.
3. Bounded XML decompression and transactional per-file ingestion.
4. DeleteCitation tombstones and explicit reinstatement policy.
5. Origin-pinned HTTPS transport that validates redirects before contact and pins the validated DNS address to the socket.
6. Immutable FAISS generation directory and manifest binding index and identifier hashes.
7. Reproducible ranking/evaluation artifacts and a TREC-compatible metric harness.
8. Clear separation between metadata discovery, evidence verification, and scientific claim support.

## 6. Target architecture and development order

The target architecture and detailed stage gates are in `SPARK_TARGET_ARCHITECTURE.md` and `SPARK_DEVELOPMENT_ROADMAP.md`. The governing order is:

1. Close data-integrity defects and wire the coordinator into the supported ingestion workflow.
2. Freeze independent E0 queries and judgments.
3. Build and measure the complete official PubMed baseline/update corpus.
4. Compare lexical engines on identical data and qrels.
5. Add semantic retrieval, RRF and reranking only where measured gain justifies cost.
6. Complete MeSH lifecycle and source-linked evidence.
7. Harden optional MCP execution, sandbox and observability.
8. Produce a reproducible offline release profile.

## 7. Scope and evidence limitations

This v3 pass used live GitHub repository/PR/commit/CI metadata and fetched the current README, package metadata, workflow, container files, current/target architecture, roadmap, gap register, technology decisions, acceptance criteria, audit evidence, critical ingestion/snapshot/search/evidence/MCP/evaluation modules, and their principal tests. The current CI job logs were inspected for test counts and skip behavior.

No local clone or local test execution was performed in this pass. CI results are reported from GitHub Actions logs. No full PubMed corpus, local model, or MeSH production dataset was downloaded. No performance, retrieval-quality, memory, throughput, or production-scale security result is claimed. The earlier v2 evidence artifacts remain useful for the older audited commit, but they do not supersede the v3 current-head review.

## 8. Final decision

SPARK should **not replace its current core or restart from zero**. Keep Python, SQLite/FTS5, the standard-library XML path, the current evidence primitives, and the optional FAISS exact adapter as foundations. The immediate work is to close coordinator integrity gaps, connect the coordinator to the supported ingestion interface, and complete E0. Engine replacement and model adoption remain measurement decisions, not roadmap assumptions.

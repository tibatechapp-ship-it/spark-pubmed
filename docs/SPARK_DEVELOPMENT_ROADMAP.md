# SPARK — Development and Improvement Roadmap

**Roadmap date:** 2026-12-26  
**Ordering:** dependency and risk first; not effort or feature appeal.  
**No implementation is authorized by this roadmap.**

## Stage 0 — Audit closure and evidence baseline

**Goal:** complete repository-wide inventory and reconcile all evidence before code work.  
**Addresses:** incomplete tree coverage, ambiguous branch/PR states, incomplete audit coverage.  
**Components:** repository tree, all source/tests/docs/workflows/Compose/config/build files, PR and CI evidence.  
**Work:** obtain a recursive private-repository tree; enumerate all files; inspect every module and test; map claims to implementation and tests; refresh technology licenses/versions.  
**Dependencies:** none.  
**Acceptance:** every tracked file classified; each capability has code/test/evidence mapping; all unknowns explicitly recorded.  
**Evidence:** file inventory, source refs, commit SHAs, test run IDs, review notes.  
**Risk control:** do not infer uninspected files or historical branch contents.

## Stage 1 — Data integrity and source lifecycle (P0)

**Goal:** ensure the local corpus cannot silently diverge from official PubMed.  
**Addresses:** deletion handling, ordered updates, partial imports, missing checksums, no snapshot promotion.  
**Components:** Intake, parser, database schema, baseline manifest, CLI, Docker data paths.  
**Ready technologies:** official PubMed baseline/update XML, matching DTD, gzip, SHA-256 and published checksums; retain ElementTree unless tests justify lxml.  
**SPARK-specific work:** source manifest; exact bytes/checksums; typed record parser; `DeleteCitation`; ordered update coordinator; idempotency keys; quarantine; checkpoint; staged database/index; atomic promotion; recovery.  
**Dependencies:** Stage 0.  
**Tests:** baseline fixture, update add/revise/delete, duplicate/replay, truncated GZIP, malformed XML, zero accepted records, crash at each checkpoint, rollback and snapshot swap.  
**Acceptance:** same input replay produces identical state; delete removes record and FTS row; failure leaves last good snapshot intact; counts/checksums reconcile with manifest.  
**Evidence:** source manifests, run logs, before/after DB counts, hash reports, crash-recovery test outputs.  
**Risk control:** preserve raw artifacts; never mutate the only good snapshot.

## Stage 2 — E0 query set, judgments and freeze

**Goal:** create the independent reference set before retrieval tuning or engine selection.  
**Addresses:** empty templates, no dual judgments, no adjudication, no frozen qrels.  
**Components:** E0 protocol, query validator, anchor registry, pool/judgment files, evaluation CLI.  
**Ready technologies:** existing validator; optional independent metric cross-check with ir-measures after license/version review.  
**SPARK-specific work:** 50 eligible independent queries; topic rationale; anchors verified against the identified corpus; blinded candidate pool process; two independent reviewers; adjudication log; coverage report; hashes and immutable freeze manifest; resolve protocol sequencing for pool construction without tuning against the final set.  
**Dependencies:** Stage 1 corpus identity and reliable record lookup.  
**Tests:** leakage, duplicate queries, eligibility, anchor existence, assessor disagreement, missing judgments, U handling, denominator, pool coverage and hash immutability.  
**Acceptance:** all protocol gates are met and reviewers approve a frozen version. E0 is a pilot, not a claim of broad statistical representativeness.  
**Evidence:** 50-query CSV, restricted anchor source log, two judgment sets, adjudication record, coverage report, corpus manifest and freeze manifest.  
**Risk control:** keep authoring blind; separate development and future holdout; no tuning on frozen judgments.

## Stage 3 — Reproducible E1 full-corpus baseline

**Goal:** build and measure a complete official PubMed snapshot with the current lexical baseline.  
**Addresses:** one-shard-only preflight, no full import, no throughput/RAM/index footprint.  
**Components:** Intake, SQLite/FTS5, manifest, evaluation runner, Run Capsule, Docker.  
**Ready technologies:** current SQLite/FTS5 baseline; official PubMed artifacts; pinned runtime.  
**SPARK-specific work:** full baseline download/verification, import, reconciliation, reproducible query run and run capsule.  
**Dependencies:** Stages 1 and 2.  
**Tests:** complete corpus counts, record identity, FTS integrity, deterministic results, restart and offline rerun.  
**Acceptance:** all source artifacts verified; complete import; exact record counts and exclusions explained; p50/p95/max query latency, indexing throughput, peak RSS, DB/index size and cold start recorded.  
**Evidence:** artifact hashes, import manifest, DB integrity report, benchmark outputs, capsule verification.  
**Risk control:** staged disk/RAM budget and resumable download/import.

## Stage 4 — Retrieval engine comparison (E2)

**Goal:** determine whether current FTS5 should remain or be replaced.  
**Addresses:** unmeasured lexical quality and scale.  
**Components:** retrieval adapter, analyzer, query parser, evaluation harness.  
**Ready technologies:** SQLite FTS5, Tantivy, Apache Lucene; no custom engine.  
**SPARK-specific work:** common adapter contract, analyzer parity, field weights, deterministic ranking, update/delete semantics.  
**Dependencies:** frozen E0 and E1 baseline.  
**Tests:** same corpus, same queries, same filters and candidate depth; Recall@100, MRR@10, nDCG@10, P@k, latency, build time, RSS and disk.  
**Acceptance:** documented decision with measured quality/operational trade-offs; keep FTS5 if no candidate wins materially.  
**Evidence:** raw runs, qrels, metric output, environment manifest, index sizes and decision record.  
**Risk control:** no migration until an alternative passes parity and rollback tests.

## Stage 5 — Biomedical semantic retrieval and reranking

**Goal:** test whether dense retrieval and reranking add measurable value.  
**Addresses:** disconnected optional adapters and unproven semantic gain.  
**Components:** semantic adapter, vector index, retrieval orchestrator, rerank adapter.  
**Ready technologies:** MedCPT query/article encoders, MedCPT Cross-Encoder, Sentence Transformers, FAISS Flat; later HNSW/IVF only if needed.  
**SPARK-specific work:** document encoding manifest, incremental vector lifecycle, channel result schema, candidate dedupe, RRF trace, rerank limits.  
**Dependencies:** Stages 2–4.  
**Tests:** local-only model load, hash verification, exact vector baseline, ANN recall versus exact, query/document preprocessing, model offline test, MRR/Recall/nDCG gain, CPU/GPU latency and memory.  
**Acceptance:** adopt only channels with reproducible E0 gain and acceptable resource cost; no score or weight tuning on final holdout.  
**Evidence:** model/tokenizer hashes, hardware manifest, candidate runs, metrics and resource profiles.  
**Risk control:** optional extras and CPU fallback; never auto-download.

## Stage 6 — MeSH lifecycle and evidence strengthening

**Goal:** make concept expansion version-correct and evidence source-linked.  
**Addresses:** descriptor-only ingestion, stale terminology, weak source-span lineage.  
**Components:** MeSH importer, terminology schema, provenance and evidence APIs.  
**Ready technologies:** official MeSH XML/RDF, DTD, annual descriptors/qualifiers, daily SCR data.  
**SPARK-specific work:** versioned terminology snapshot, graph relationships, release deltas, field-level source mapping, offsets and source artifact identity.  
**Dependencies:** Stage 1; E0 for measuring expansion value.  
**Tests:** DTD, descriptor/qualifier/SCR coverage, tree consistency, daily delta replay, removed term, rollback, Unicode offsets and quote verification.  
**Acceptance:** release identity is explicit; no stale terms after replacement; every evidence result resolves to source/version/field.  
**Evidence:** release manifest, validation report, coverage counts and evidence fixtures.  
**Risk control:** preserve prior MeSH snapshots and never infer scientific support from term match.

## Stage 7 — MCP, runtime hardening and observability

**Goal:** expose only approved SPARK capabilities through a secure optional bridge.  
**Addresses:** metadata-only discovery, redirect/SSRF risk, missing sandbox execution evidence, thin telemetry.  
**Components:** MCP bridge, CLI/library API, OCI runtime, audit log, observability.  
**Ready technologies:** optional MCP SDK, OCI/Docker, seccomp, rootless mode, SBOM/attestation, OpenTelemetry.  
**SPARK-specific work:** disable auto redirects; egress validation; schema allowlists; explicit tool permissions; per-call audit; isolated worker; bounded resources; run traces.  
**Dependencies:** Stages 1, 3 and 6.  
**Tests:** redirect chain, DNS rebinding, private IP, schema fuzzing, cancellation, output cap, malicious tool output, no-network runtime, read-only root, CPU/RAM/PID/time limits.  
**Acceptance:** no server acquisition/execution by discovery; only reviewed immutable artifacts; adversarial tests pass; offline behavior and telemetry proven.  
**Evidence:** threat model, SBOM, image digest, sandbox test reports and invocation audit.  
**Risk control:** no Docker socket, no host mounts, no network by default, no secrets in image or arguments.

## Stage 8 — Release and support profile

**Goal:** publish a reproducible, supportable local retrieval engine.  
**Addresses:** missing release artifacts, reproducibility, documentation and support guarantees.  
**Components:** packaging, CLI, docs, CI, lockfiles, image.  
**Ready technologies:** Python packaging, pinned wheels, OCI images, SBOM and signed attestations.  
**SPARK-specific work:** support matrix, upgrade/rollback, data migration, release notes, offline bundle, clear non-claims.  
**Dependencies:** all prior release gates.  
**Acceptance:** clean install on supported profiles; offline full workflow; signed/attested release; reproducible capsule; all quality/security/data gates green.  
**Evidence:** release artifact hashes, provenance, CI matrix, full E2E report, performance envelope and known limitations.  
**Risk control:** release only profiles with demonstrated platform compatibility.

## Sequencing rule

Data integrity precedes benchmark construction; E0 precedes retrieval selection/tuning; full-corpus measurements precede scale architecture decisions; semantic/reranking adoption follows measured lexical baseline; MCP execution follows the sandbox threat model. Do not parallelize work across these gates if it would contaminate evaluation or conceal data defects.

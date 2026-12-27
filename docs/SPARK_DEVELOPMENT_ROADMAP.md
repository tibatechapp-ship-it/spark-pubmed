# SPARK — Development and Improvement Roadmap

> **[Superseded — 2026-12-27]** هذه النسخة (v2) تجاوزها التدقيق v3 المُنفَّذ: الانسحاب الحالي في `docs/audit-v3/` وحالة التنفيذ في `docs/audit-v3/IMPLEMENTATION_STATUS.md`. تُترك هنا للسجل التاريخي فقط.

**Roadmap date:** 2026-12-26 (v2 refresh)  
**Ordering:** dependency and risk first; not effort or feature appeal.  
**No implementation is authorized by this roadmap.** PR #12 already delivers a verified subset of Stage 1/7 hardening as an unmerged draft; everything else below remains to be built after roadmap approval.

## Stage 0 — Audit closure and evidence baseline

**Goal:** complete repository-wide inventory and reconcile all evidence before code work.  
**Addresses:** incomplete tree coverage, ambiguous branch/PR states, unverified audit claims.  
**Components:** repository tree, source/tests/docs/workflows/config/build files, PR and CI evidence.  
**Ready technologies:** git clone/API inspection; PyPI JSON API; official NLM/MCP/Lucene/GHSA pages.  
**SPARK-specific work:** map every claim to implementation, tests and evidence; refresh licenses/versions.  
**Dependencies:** none.  
**Tests:** full unit suite executed locally; probe reproduction of every claimed defect.  
**Acceptance:** every tracked file classified; each capability has a code/test/evidence mapping; unknowns explicit.  
**Evidence:** file inventory, source refs, commit SHAs, test run outputs, `SPARK_CLAIM_VERIFICATION.md`.  
**Risk control:** never infer uninspected files or historical branch contents.  
**Status (v2):** substantially complete — 56 tracked files inventoried from a full clone, all modules/tests read, 76 tests executed on Python 3.12.16, 15 probe scenarios reproduced, external versions verified. Remaining closure action: merge decisions on PRs #10/#11/#12.

## Stage 1 — Data integrity and source lifecycle (P0)

**Goal:** ensure the local corpus cannot silently diverge from official PubMed.  
**Addresses:** ordered updates, snapshot promotion, checksum manifests, schema/WAL lifecycle. (Per-record deletion is already fixed on PR #12.)  
**Components:** intake, parser, database schema, baseline manifest, CLI, Docker data paths.  
**Ready technologies:** official PubMed baseline/update XML in numerical order, matching DTD, gzip + SHA-256/published checksums; ElementTree unless tests justify lxml.  
**SPARK-specific work:** source manifest; exact bytes/checksums; typed record parser; ordered update coordinator with checkpoints; idempotent replay; quarantine; staged database/index; atomic promotion; recovery; schema versioning + WAL profile.  
**Dependencies:** Stage 0 (PR #12 merged).  
**Tests:** baseline fixture; add/revise/delete replay; duplicate/replay idempotency; truncated GZIP; malformed XML; zero accepted records; crash at each checkpoint; rollback and snapshot swap.  
**Acceptance:** same input replay produces identical state; failure leaves last good snapshot intact; counts/checksums reconcile with manifest.  
**Evidence:** source manifests, run logs, before/after counts, hash reports, crash-recovery outputs.  
**Risk control:** preserve raw artifacts; never mutate the only good snapshot.

## Stage 2 — E0 query set, judgments and freeze

**Goal:** create the independent reference set before retrieval tuning or engine selection.  
**Addresses:** empty templates, no dual judgments, no adjudication, no frozen qrels.  
**Components:** E0 protocol, PR #10 query validator/coverage tooling (unmerged), anchor registry, pool/judgment files, evaluation CLI.  
**Ready technologies:** existing validator; optional `ir-measures` 0.4.3 cross-check after license review.  
**SPARK-specific work:** 50 eligible independent queries; anchors verified against the identified corpus; blinded pool; two reviewers; adjudication log; coverage report; hashes and immutable freeze; expose the strict-coverage CLI switch from PR #10.  
**Dependencies:** Stage 1 corpus identity.  
**Tests:** leakage, duplicates, eligibility, anchor existence, assessor disagreement, missing judgments, U handling, pool coverage, hash immutability.  
**Acceptance:** all protocol gates met and reviewers approve a frozen version; E0 is a pilot, not a representativeness claim.  
**Evidence:** 50-query CSV, restricted anchor log, two judgment sets, adjudication record, coverage report, freeze manifest.  
**Risk control:** author blind; separate future holdout; no tuning on frozen judgments.

## Stage 3 — Reproducible E1 full-corpus baseline

**Goal:** build and measure a complete official PubMed snapshot with the current lexical baseline.  
**Addresses:** no full import, no throughput/RAM/index footprint, no offline workload.  
**Components:** intake, SQLite/FTS5, manifest, evaluation runner, Run Capsule, Docker.  
**Ready technologies:** current baseline; official artifacts; pinned runtime.  
**SPARK-specific work:** full download/verification, import, reconciliation, reproducible query run and capsule.  
**Dependencies:** Stages 1–2.  
**Tests:** corpus counts, record identity, FTS integrity, deterministic results, restart, offline rerun.  
**Acceptance:** artifacts verified; complete import with explained exclusions; p50/p95/max latency, throughput, peak RSS, DB/index size, cold start recorded.  
**Evidence:** artifact hashes, import manifest, integrity report, benchmark outputs, capsule verification.  
**Risk control:** staged disk/RAM budget; resumable download/import.

## Stage 4 — Retrieval engine comparison (E2)

**Goal:** determine whether FTS5 should remain or be replaced.  
**Addresses:** unmeasured lexical quality and scale.  
**Components:** retrieval adapter, analyzer, query parser, evaluation harness.  
**Ready technologies:** SQLite FTS5, Tantivy 0.27.0, Lucene 10.6.1; no custom engine.  
**SPARK-specific work:** common adapter contract, analyzer parity, field weights, deterministic ranking, update/delete semantics.  
**Dependencies:** frozen E0 + E1 baseline.  
**Tests:** same corpus/queries/filters/depth; Recall@100, MRR@10, nDCG@10, P@k, latency, build time, RSS, disk.  
**Acceptance:** documented decision with measured trade-offs; keep FTS5 absent a material, reproducible win.  
**Evidence:** raw runs, qrels, metric output, environment manifest, decision record.  
**Risk control:** no migration before parity + rollback tests pass.

## Stage 5 — Biomedical semantic retrieval and reranking

**Goal:** test whether dense retrieval and reranking add measurable value.  
**Addresses:** disconnected adapters and unproven semantic gain (G-007).  
**Components:** semantic adapter, vector index, retrieval orchestrator, rerank adapter.  
**Ready technologies:** MedCPT encoders/Cross-Encoder, Sentence Transformers 6.3.0, FAISS Flat 1.16.1; HNSW/IVF only later.  
**SPARK-specific work:** encoding manifest, incremental vector lifecycle, channel result schema (G-022), candidate dedupe, RRF trace, rerank limits.  
**Dependencies:** Stages 2–4.  
**Tests:** local-only load, hash verification, exact vector baseline, ANN-vs-exact recall, preprocessing, offline test, MRR/Recall/nDCG gain, CPU latency/memory.  
**Acceptance:** adopt only channels with reproducible E0 gain at acceptable resource cost; no tuning on the final holdout.  
**Evidence:** model/tokenizer hashes, hardware manifest, runs, metrics, resource profiles.  
**Risk control:** optional extras + CPU fallback; never auto-download.

## Stage 6 — MeSH lifecycle and evidence strengthening

**Goal:** make concept expansion version-correct and evidence source-linked.  
**Addresses:** descriptor-only ingestion, no release versioning, weak source lineage (G-005/G-006/G-011 remainder).  
**Components:** MeSH importer, terminology schema, provenance/evidence APIs.  
**Ready technologies:** official MeSH XML/RDF, DTD, annual descriptors/qualifiers, daily SCR.  
**SPARK-specific work:** versioned terminology snapshot, tree relationships, release deltas, field-level source mapping, offsets and artifact identity.  
**Dependencies:** Stage 1; E0 for measuring expansion value.  
**Tests:** DTD validation, per-class coverage, tree consistency, daily delta replay, removed terms, rollback, Unicode offsets.  
**Acceptance:** release identity explicit; no stale terms after replacement; every evidence result resolves to source/version/field.  
**Evidence:** release manifest, validation report, coverage counts, evidence fixtures.  
**Risk control:** preserve prior snapshots; never infer scientific support from term match.

## Stage 7 — MCP, runtime hardening and observability

**Goal:** expose only approved SPARK capabilities through a secure optional bridge.  
**Addresses:** metadata-only discovery, residual DNS-rebinding TOCTOU, missing sandbox evidence, thin telemetry. (Pre-connection redirect/origin/DNS validation already delivered by PR #12.)  
**Components:** MCP bridge/server, CLI/library API, OCI runtime, audit log, observability.  
**Ready technologies:** MCP SDK 2.4.1, OCI/Docker, seccomp, rootless mode, SBOM/attestation, OpenTelemetry.  
**SPARK-specific work:** pinned-connection client or egress policy to close the rebinding window; schema allowlists; explicit tool permissions; per-call audit; isolated worker; bounded resources; run traces.  
**Dependencies:** Stages 1, 3, 6.  
**Tests:** redirect chains, live DNS-rebinding exercise, private IP, schema fuzzing, cancellation, output caps, malicious tool output, no-network runtime, read-only root, CPU/RAM/PID/time limits.  
**Acceptance:** no execution from discovery; only reviewed immutable artifacts; adversarial tests pass; offline behavior and telemetry proven.  
**Evidence:** threat model, SBOM, image digest, sandbox reports, invocation audit.  
**Risk control:** no Docker socket, no host mounts, no network by default, no secrets.

## Stage 8 — Release and support profile

**Goal:** publish a reproducible, supportable local retrieval engine.  
**Addresses:** release artifacts, reproducibility, documentation, support guarantees (G-019/G-020 remainder).  
**Components:** packaging, CLI, docs, CI, lockfiles, image.  
**Ready technologies:** Python packaging, pinned wheels, OCI digest-pinned images, SBOM + signed attestations.  
**SPARK-specific work:** support matrix, upgrade/rollback, data migration, release notes, offline bundle, explicit non-claims.  
**Dependencies:** all prior gates.  
**Acceptance:** clean install on supported profiles; offline full workflow; signed/attested release; reproducible capsule; all gates green.  
**Evidence:** artifact hashes, provenance, CI matrix, full E2E report, performance envelope, known limitations.  
**Risk control:** release only demonstrated profiles.

## Sequencing rule

Data integrity precedes benchmark construction; E0 precedes retrieval selection/tuning; full-corpus measurements precede scale decisions; semantic/reranking adoption follows a measured lexical baseline; MCP execution follows the sandbox threat model. Do not parallelize across these gates if it would contaminate evaluation or conceal data defects.

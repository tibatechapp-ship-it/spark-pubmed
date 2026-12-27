# SPARK — Development and Improvement Roadmap (v3)

**Roadmap snapshot:** 2026-12-26  
**Reviewed main:** `7e101ea926ee62bd2b7938953a998dce861af336`  
**Authorization:** planning only. This document does not authorize implementation.  
**Ordering:** correctness and dependencies first, not feature appeal or ease.

## Stage 0 — Audit closure and baseline contract

**Goal:** establish one current source of truth for repository state and capability claims.  
**Addresses:** stale architecture/gap/roadmap records after PRs #10–#14; mismatch between code, CLI and feature labels.  
**Components:** README, architecture docs, gap register, CI, source/test inventory.  
**Reuse:** GitHub metadata, existing CI, existing audit evidence, PyPI and official technical documentation.  
**SPARK work:** keep a current commit/PR/CI ledger; distinguish implemented, integrated, measured and accepted.  
**Dependencies:** none.  
**Tests:** document-link validation, architecture/code mapping, report consistency.  
**Acceptance:** all capability labels match current code and CLI; no stale merged/open PR statements.  
**Evidence:** exact main SHA, PR state, CI run, file inventory and evidence grades.  
**Risk:** documentation can lag again; tie every status to a commit and date.

## Stage 1 — Close PubMed ingestion integrity (P0)

**Goal:** prevent incomplete, stale, changed or malformed files from replacing a valid corpus.  
**Addresses:** G-032–G-038 and coordinator/CLI disconnect G-035.  
**Components/files:** `source_manifest.py`, `update_coordinator.py`, `ingest_journal.py`, `snapshot_manager.py`, `integrity.py`, `ingest.py`, `cli.py`, related tests.  
**Reuse:** current ordered coordinator, SHA-256/MD5 utilities, gzip/ElementTree, SQLite transactions, current snapshot generation/pointer code.  
**SPARK-specific work:** exact-byte staging; parsed/accepted/rejected/deleted reconciliation; zero-accepted fail-closed; DTD policy; CLI status/verify/rollback/migration; full FTS set equality; full release validation; lock/rollback semantics.  
**Dependencies:** Stage 0.  
**Tests:** baseline/update numbering; 2026 continuation sequence; duplicate/replay/stale/gap; source mutation between hash and parse; Add/Revise/Delete; empty/malformed/mixed records; checksum mismatch; crash at every file and promotion checkpoint; concurrent ingest/rollback; FTS duplicate/missing pair; full hash and rollback.  
**Acceptance:** replay is idempotent; all source events reconcile; no stale/mutated/partial input can promote; failed run leaves active generation unchanged; CLI uses the coordinator by explicit operator choice; legacy database migration is safe.  
**Evidence:** immutable source manifests, before/after counts, quarantine ledger, fault-injection logs, active-pointer history, full integrity report.  
**Risk:** disk requirement for source/staging copies; mitigate with capacity preflight and bounded cleanup that never deletes active/last-good generations.

## Stage 2 — Freeze independent E0 evaluation

**Goal:** establish a defensible relevance reference before tuning retrieval.  
**Addresses:** G-040 and G-044.  
**Components/files:** `docs/e0/`, `e0_queries.py`, `evaluation.py`, `eval_harness.py`, CLI and review artifacts.  
**Reuse:** existing query validator, R/N/U evaluator, TREC qrels/runfile support, ir-measures cross-check.  
**SPARK-specific work:** 50 independent eligible queries, anchors, blinded pool, two independent assessors, adjudication, coverage report, immutable freeze manifest and separate holdout.  
**Dependencies:** Stage 1 corpus identity and stable corpus snapshot.  
**Tests:** identifier leakage, duplicate wording, strata, anchors, dual judgments, assessor disagreement, adjudication, U/unjudged coverage, qrels/runfile roundtrip, metric parity and freeze hash.  
**Acceptance:** approved 50-query pilot and complete judgment pool; every metric denominator and unjudged count documented; no tuning on the frozen holdout.  
**Evidence:** query CSV, restricted anchor log, assessor files, adjudication log, qrels, pool manifest, validator output and SHA-256 freeze manifest.  
**Risk:** assessor bias and pool incompleteness; use blinding, independent authoring and a later holdout.

## Stage 3 — E1 full PubMed corpus baseline

**Goal:** import and measure the complete official PubMed baseline plus ordered updates.  
**Addresses:** G-043 and G-045.  
**Components:** source acquisition, manifest, coordinator CLI, SQLite/FTS5, capsule, Docker.  
**Reuse:** NLM source artifacts and official MD5 sidecars; current parser/index; existing capsule.  
**SPARK-specific work:** full artifact acquisition and checksums; DTD matching; full import; counts/rejections/duplicates reconciliation; reproducible lexical run; offline rerun.  
**Dependencies:** Stage 1 and Stage 2.  
**Tests:** all-artifact checksum, record counts, duplicate policy, FTS consistency, update/delete replay, restart, backup/restore and offline E2E.  
**Acceptance:** every official artifact is accounted for; unexplained drops are zero; import is reproducible; p50/p95/max latency, throughput, peak RSS, DB/index bytes and cold-start are recorded.  
**Evidence:** raw artifact manifest, import journal, counts, integrity report, capsule, hardware/runtime manifest and benchmark outputs.  
**Risk:** large disk/RAM and acquisition interruptions; preflight storage and resumable staged download.

## Stage 4 — Lexical engine comparison (E2)

**Goal:** decide whether FTS5 remains or another mature lexical engine materially improves SPARK.  
**Addresses:** G-057 and unmeasured lexical quality.  
**Components:** retrieval adapter, analyzers, field schema, evaluation harness.  
**Reuse:** SQLite FTS5, Tantivy, Apache Lucene; no custom search engine.  
**SPARK-specific work:** common adapter, equivalent field weights/tokenization/query filters, deterministic ranking and update/delete parity.  
**Dependencies:** frozen E0 and E1.  
**Tests:** same corpus, qrels, queries, analyzer semantics, candidate depth and hardware; Recall@100, MRR@10, nDCG@10, P@k, Judged@k, latency, build time, RSS and disk.  
**Acceptance:** documented decision; keep FTS5 unless an alternative shows repeatable, material benefit with operational parity.  
**Evidence:** raw runs, qrels, analyzer manifests, metrics, resource profiles and decision record.  
**Risk:** analyzer mismatch invalidates comparison; use shared fixtures and explicit parity reports.

## Stage 5 — Hybrid retrieval and biomedical reranking

**Goal:** integrate lexical and semantic channels only if they improve frozen evaluation.  
**Addresses:** G-042, G-047, G-050 and G-051.  
**Components/files:** `retrieval.py`, `semantic.py`, `vector_index.py`, `rerank.py`, new typed channel/orchestrator modules, CI.  
**Reuse:** Sentence Transformers, MedCPT, FAISS Flat, weighted RRF, Cross-Encoder.  
**SPARK-specific work:** model artifact manifest; cached model lifecycle; corpus-generation/vector binding; typed result schema; candidate accounting/dedupe; RRF contribution trace; bounded rerank and stable PMID output.  
**Dependencies:** Stages 2–4.  
**Tests:** local-only model load; hash verification; exact-vector parity; update/delete propagation; deterministic fusion; candidate caps; channel ablations; CPU/GPU resource and latency.  
**Acceptance:** measured gain on development E0 without holdout leakage; resource cost within published profile; every result carries channel/model/corpus identity.  
**Evidence:** model/tokenizer hashes, exact vectors, runfiles, metrics, ablations, resource logs and CI results.  
**Risk:** model drift, memory and CPU latency; optional profiles and explicit resource budgets.

## Stage 6 — MeSH lifecycle and source-linked evidence

**Goal:** make terminology and evidence version-correct.  
**Addresses:** G-041, G-046 and G-056.  
**Components:** `mesh.py`, schema migrations, evidence resolver, snapshot manifests.  
**Reuse:** official MeSH XML/RDF, annual descriptor/qualifier files, daily SCR updates, existing SHA-256 and offset primitives.  
**SPARK-specific work:** qualifier/SCR import; release and DTD identity; tree graph and retired concepts; delta replay/rollback; raw source artifact lineage; Unicode offset contract.  
**Dependencies:** Stage 1; Stage 2 for evaluating expansion gains.  
**Tests:** DTD validation, class coverage, tree consistency, daily delta replay, deleted/replaced concepts, snapshot rollback, source tampering and Unicode offset roundtrip.  
**Acceptance:** every search run names its MeSH release; no stale concepts after replacement; evidence resolves to source release/artifact/field/span.  
**Evidence:** release manifests, counts by class, delta logs, rollback report and evidence fixtures.  
**Risk:** vocabulary licensing and source-version drift; use official data and retain release terms.

## Stage 7 — MCP security, offline runtime and observability

**Goal:** enable only approved integrations within a verifiable security boundary.  
**Addresses:** G-039, G-045 and G-055.  
**Components:** MCP SDK integration, OCI profile, HTTP transport, structured logs and metrics.  
**Reuse:** MCP SDK v2, existing origin-pinned HTTP transport, Docker rootless/seccomp, OpenTelemetry API/SDK.  
**SPARK-specific work:** fix v2 protocol tests; server manifest validation; approval states; explicit tool allowlist; isolated worker; cancellation and audit; resource caps; no-egress default.  
**Dependencies:** Stages 1 and 3; Stage 6 for evidence tools.  
**Tests:** redirect chains, DNS rebinding, private IPs, schema fuzzing, malicious metadata/output, cancellation, sandbox escape, network-none full workload and resource limits.  
**Acceptance:** no discovery-triggered execution; approved immutable artifacts only; adversarial tests pass; telemetry works locally without external service.  
**Evidence:** threat model, CI logs, SBOM, image digest, sandbox report, audit log and offline workload report.  
**Risk:** external server behavior and supply chain; default-deny and manual approval.

## Stage 8 — Release and support profile

**Goal:** publish a reproducible, supportable offline retrieval package.  
**Addresses:** supply-chain, migration and support gaps.  
**Components:** package metadata, lockfiles, image, docs, migration and support matrix.  
**Reuse:** Python packaging, OCI, SBOM standards, provenance/attestation tools.  
**SPARK-specific work:** clean install, offline wheel/model/data bundle, schema upgrade, rollback, release notes and support matrix.  
**Dependencies:** all preceding gates.  
**Tests:** clean-room install, hash-locked build, offline E2E, upgrade/rollback, supported platform matrix, reproducible capsule.  
**Acceptance:** every advertised profile has complete evidence; no unverified capability is described as supported.  
**Evidence:** signed artifacts, SBOM, image digest, CI matrix, full E2E and performance envelope.  
**Risk:** mutable upstream artifacts; immutable digests and controlled update process.

## Sequencing rules

- Stage 1 precedes full-corpus import and E0 corpus anchoring.
- E0 freeze precedes retrieval tuning and engine/model selection.
- E1 full-corpus measurements precede scale architecture.
- Semantic, RRF weights and reranking are adopted only after lexical baseline and ablations.
- MCP execution follows sandbox/threat-model acceptance.
- PMC and distributed deployment remain deferred until PubMed core gates pass.

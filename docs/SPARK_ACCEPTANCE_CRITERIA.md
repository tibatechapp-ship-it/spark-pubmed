# SPARK — Acceptance Criteria and Verification Contract

> **[Superseded — 2026-12-27]** هذه النسخة (v2) تجاوزها التدقيق v3 المُنفَّذ: الانسحاب الحالي في `docs/audit-v3/` وحالة التنفيذ في `docs/audit-v3/IMPLEMENTATION_STATUS.md`. تُترك هنا للسجل التاريخي فقط.

This document defines evidence required to move a capability from prototype to accepted. Passing unit tests alone is never sufficient.

## Global rules

- Every run records commit, Python/runtime, dependency lock, source/model hashes, configuration and UTC timestamp.
- Every corpus/index has an immutable release ID and reproducible build manifest.
- No test result may be claimed unless its command, environment and output exist.
- All failure/skip/quarantine counts are visible; silent drops are forbidden.
- No retrieval quality claim before E0 freeze and full benchmark report.
- No network fallback in offline profiles.
- No MCP package execution based only on registry metadata.

## Test taxonomy and metric protocol (v2)

| Test class | Scope | Where it applies | Tooling |
|---|---|---|---|
| Unit | Pure functions and module contracts | Existing 13 test files + per-fix regression files (`tests/test_audit_fixes.py` pattern) | stdlib `unittest`, `ruff` |
| Integration | Multi-component flows (ingest→index→search→evidence; channel→fusion→rerank) | Stages 1, 5 | stdlib + deterministic fixtures |
| End-to-end | CLI/container against staged corpus, network off | Stages 3, 7, 8 | Docker/compose, `--network none` |
| Data integrity | Add/revise/delete replay, ordering, crash/recovery, checksums | Stage 1 | Fixture corpus + checkpoint fault injection |
| Retrieval quality | Frozen-set scoring per query and aggregate | Stages 2–5 | Frozen E0 qrels; optional `ir-measures` parity |
| Engine comparison | Same corpus/queries/analyzer across engines | Stage 4 | Shared adapter harness |
| Hybrid & rerank gain | Channel deltas with and without each stage | Stage 5 | Ablation runs on frozen set |
| Evidence/citation | Quote offsets, Unicode, tamper, deletion status | Stage 6 | Roundtrip fixtures |
| Security | Redirect chains, DNS rebinding, private IPs, schema fuzzing, sandbox escape | Stages 1, 7 | Adversarial suites, loopback servers, mock resolvers |
| Offline/container | No-network full workload, hardened profile, limits | Stages 3, 7, 8 | Docker `--network none`, read-only root, cap-drop |
| Performance/pressure | Latency percentiles, throughput, peak RSS, index size, restart | Stage 3 | Recorded hardware manifest, repeated runs |
| Compatibility | Python 3.12–3.15 core; extras per supported minor | CI matrix | Current CI + extras uplift tests |

**Metric definitions (single source of truth):** `Recall@k` = adjudicated-relevant retrieved in top-k / total adjudicated-relevant in pool; `Precision@k` = relevant in top-k / k; `MRR@10` = mean over queries of 1/rank of first relevant within 10; `nDCG@10` with R=2/N=1/U=0 gains, log2 discount; `Judged@k` = fraction of top-k carrying a judgment. Latency reported as p50/p95/max over ≥ 3 warm runs after one cold run; resources as peak RSS and index bytes. Every reported number must be reproducible from a stored run artifact; no number is cited from documentation.

**Measured baseline at v2 (facts, not quality claims):** `main` — 76 unit tests, 74 pass / 2 skipped (faiss extras absent), Python 3.12.16, expat 2.11.0; PR #12 branch — 97 tests pass / 2 skipped, `ruff` clean, CI 7 jobs green. No benchmark, coverage or capacity number exists yet; none may be inferred from these counts.

## Data and ingestion

| Gate | Acceptance |
|---|---|
| Source identity | Release, artifact URL/name, exact byte size, retrieval UTC, published checksum and local SHA-256 recorded for every file |
| XML validity | Matching DTD/version identified; malformed/truncated files fail or quarantine with explicit count |
| Baseline | Complete artifact set verified; parsed/accepted/rejected/duplicate counts reconcile and explain all differences |
| Updates | New/revised/deleted records applied in source order; replay is idempotent |
| Delete correctness | Deleted PMID absent from canonical store and all derived indexes after update |
| Crash recovery | Failure at every checkpoint leaves last promoted snapshot usable; replay resumes without duplicate effects |
| Empty input | Zero parsed or zero accepted records fails closed unless explicit partial mode is supplied |
| Snapshot | Staging snapshot is promoted atomically only after checks pass; previous snapshot retained for rollback |

## Retrieval and ranking

| Gate | Acceptance |
|---|---|
| Lexical contract | Query normalization, analyzer, fields, filters, BM25 parameters and tie-breaking are recorded |
| Semantic contract | Model/tokenizer immutable revisions and SHA-256; local-only loading; fixed text construction and truncation |
| Vector integrity | Vector IDs map one-to-one to corpus snapshot; manifest binds index, IDs and model; missing/partial files fail closed |
| Fusion | Stable PMID dedupe; per-channel rank/score/latency; exact RRF contributions; weights frozen and versioned |
| Rerank | Candidate cap enforced; top-k deterministic; model load and query latency measured |
| Quality | Per-query and aggregate MRR@10, pooled Recall@100, nDCG@10, P@5/P@10, Judged@100; publish pool depth and U/unjudged counts |
| Comparison | Same corpus, query set, qrels, fields, analyzer, filters, top-k, hardware and cache protocol |
| Performance | p50/p95/max query latency; build time; records/sec; peak RSS/VRAM; index bytes; cold start |

## E0 freeze

- Exactly 50 eligible pilot queries or a formally versioned protocol amendment.
- Independent authoring and documented sampling rationale.
- Inclusion/exclusion criteria and at least one independently verified anchor per query.
- No PMID/DOI/title/URL leakage in retrieval-visible query text.
- Blinded candidate pool with contributor/rank metadata retained separately.
- Two independent judgments per pooled record or a documented exception; all disagreements adjudicated.
- R/N/U labels, assessor IDs, timestamps and rationale preserved.
- No query with zero adjudicated relevant records at freeze.
- Corpus and all E0 files SHA-256 hashed.
- Validator report, human approvals and immutable freeze manifest.
- A separate future holdout is required after E0 has informed tuning.

## Evidence and provenance

- Every evidence item resolves to PMID, source release, source artifact, record hash, field, text normalization version and exact offsets.
- Quote occurrence, record integrity and scientific claim support are separate status fields.
- Unicode offsets have a documented unit and roundtrip fixture.
- Tampered/missing source artifacts fail verification.
- Capsule integrity is not described as signature or trusted timestamp unless cryptographic attestation is added.

## MeSH

- Release ID, DTD, source URL, retrieval timestamp and checksum recorded.
- Descriptor, qualifier and SCR record types handled according to the selected NLM release.
- Tree numbers/relationships preserved; deleted/retired concepts handled.
- Daily SCR update replay is idempotent.
- A new release can be built side-by-side and atomically promoted/rolled back.
- Search expansion reports the exact MeSH release and terms applied.

## MCP and network security

- Redirects are not followed automatically; every hop is validated before connection.
- Reject loopback, private, link-local, multicast and reserved IP destinations; mitigate DNS rebinding.
- HTTPS and trusted-origin policy are enforced; response bytes, timeouts, pages and output sizes are capped.
- Registry metadata is untrusted and cannot authorize installation or execution.
- Tool schemas are strict; explicit allowlists; cancellation and audit records.
- Sandbox: non-root/rootless where possible, read-only root, no-new-privileges, drop capabilities, seccomp, no Docker socket, no host network/mounts, network off by default, CPU/RAM/PID/time/output limits.
- Adversarial tests cover malicious tool descriptions/output, redirect chains, DNS changes, oversized payloads, malformed schemas and cancellation.

## Runtime, packaging and supply chain

- CI matrix passes for every declared core Python version.
- Optional extras have their own supported Python/platform matrix; unsupported combinations are explicit.
- Build dependencies and runtime dependencies are pinned/locked with hashes for release profiles.
- Container base images are digest-pinned; actions are immutable SHA-pinned.
- Offline wheelhouse and model/data bundles are complete; no network access is required at runtime.
- SBOM and license report are generated; artifacts have verifiable provenance/attestation.
- Full-corpus E2E runs with resource limits and network disabled.

## Release gate

A release is accepted only when data integrity, E0, E1 performance, retrieval quality, MeSH, evidence, network security, offline runtime, packaging and rollback criteria all have attached evidence. Any unsupported or untested capability remains labeled partial/unsupported/not assessed; it is not silently promoted to complete.

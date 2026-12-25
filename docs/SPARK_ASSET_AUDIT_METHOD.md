# SPARK Asset Audit Method

**Version:** 1.0  
**Snapshot:** 2026-12-25

## Purpose

This document defines how SPARK records reusable technical assets without confusing public availability, documented capability, successful execution, and measured benefit.

## Evidence grades

| Grade | Meaning | Allowed statement |
|---|---|---|
| E0 — Discovery | Search result or platform listing | Candidate exists |
| E1 — Source inspected | Repository/model/data card, docs, manifests, license inspected | Declared architecture and constraints recorded |
| E2 — Reproduced | Exact revision downloaded and build/tests reproduced | Build/test result at exact revision |
| E3 — Isolated | Full workflow passes with network disabled | Offline readiness demonstrated |
| E4 — Benchmarked | Same corpus, queries, hardware and protocol compared | Measured quality/resource claims |
| E5 — Accepted | License, security, offline, quality and maintenance gates pass | Approved for SPARK dependency or asset use |

Current inventory claims are predominantly E0/E1. Do not promote an item to E2–E5 without attached logs, immutable revision, environment manifest and test evidence.

## Required asset record

Every candidate must include:
- Stable asset ID and SPARK capability.
- Exact source URL and immutable revision/release.
- Artifact type: source, package, model, dataset, container, standard or data service.
- Exact license/access terms and notices.
- Dependency tree and platform constraints.
- Model/data file hashes where relevant.
- Build/install and offline procedure.
- CPU/RAM/disk/GPU requirements.
- Update cadence and maintenance activity.
- Tests and their actual execution result.
- Known limitations and security advisories.
- SPARK reuse disposition and rationale.

## Adoption gates

1. **Identity gate:** exact release/revision is pinned.
2. **Rights gate:** code, weights, datasets and source content each have valid reuse terms.
3. **Supply-chain gate:** dependencies, hashes and SBOM are recorded.
4. **Compatibility gate:** supported Python/OS/CPU/GPU and native dependencies are known.
5. **Offline gate:** no network access during the full runtime path.
6. **Correctness gate:** parser/index/output/provenance tests pass.
7. **Performance gate:** measured against the same frozen E0 corpus and queries.
8. **Maintenance gate:** upstream status and vulnerability exposure are acceptable.

## Comparison protocol

For lexical engines, hold constant:
- corpus snapshot and record eligibility,
- parsed fields and field boosts,
- tokenizer and normalization,
- exact query strings and filters,
- top-k depth,
- relevance judgments and metric implementation.

For dense retrieval, additionally hold constant:
- model revision and tokenizer,
- document text construction and truncation,
- vector dtype and normalization,
- exact/approximate index configuration,
- candidate depth and reranking depth.

Record at minimum MRR@10, Recall@100, nDCG@10, P50/P95/max query latency, index build time, records/sec, index size, peak RSS/VRAM, and cold-start time.

## Independence and leakage controls

- E0 query authors must not see retrieval results.
- Do not use E0 judgments to tune model parameters, thresholds, or fusion weights.
- Separate development and final held-out judgments.
- Record unjudged-result handling; Recall@100 is relative to the judged pool.
- Any change to parser, tokenizer, index, model, or query expansion after freeze creates a new run identity and must be documented.
- Never describe a relevance benchmark as scientific claim-support validation.

## Non-goals

This audit is not:
- A decision to select the final retrieval engine.
- Authorization to copy source code from repositories without a license.
- A claim that any external component has passed offline execution.
- A replacement for SPARK E0 or official submission validation.

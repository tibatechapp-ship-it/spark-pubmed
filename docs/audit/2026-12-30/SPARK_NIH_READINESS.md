# SPARK — NIH/NLM Challenge Readiness Assessment

> **Notice:** Challenge timelines, eligibility terms, and IP rules must be verified directly by the project owner against the official published NIH/NLM SPARK Challenge announcement before submission. Items below reflect publicly gathered parameters as of December 30, 2026 and are flagged where legal/owner verification is mandatory.

## 1. Challenge Structure & Key Milestones (External Reference)
- **Tasks:** Two tracks ($125k each = $250k total):
  1. **Task 1:** Known-Item & Provenance Retrieval
  2. **Task 2:** Open-Ended Exploratory Information Needs (synthesis, conflicting evidence, citation backing)
- **Key Deadlines (verify exact official times):**
  - Platform registration: ~Jan 1, 2027
  - NIH registration / code upload: ~Jan 14–15, 2027
  - Final submission: **Jan 31, 2027 (8:59 PM ET)**
  - Winners announced: ~Mar 30, 2027
- **Eligibility:** U.S. citizens/permanent residents or U.S.-incorporated entities for cash prizes; federal employees in official capacity ineligible.
- **Execution Constraints:** Docker image + code repo + docs for independent verification; self-contained/offline execution expected; proprietary hosted LLM APIs restricted/prohibited.

## 2. Readiness Scorecard

| Requirement | Status | Gap / Required Action |
|---|---|---|
| **Task 1 — Known-Item & Provenance** | **Strong foundation / Needs scale proof** | Exact quote-offset verification, SHA-256 provenance, retraction/erratum notices, and deletion ledger exist and pass tests. Needs full PubMed baseline ingest + `SegmentIndex` large-scale latency benchmark. |
| **Task 2 — Exploratory Synthesis** | **Not ready** | No hybrid dense+lexical+rerank CLI/API pipeline (D-10), no multi-evidence conflict/synthesis layer, and FTS5 `OR` takes ~295 s/q on 733k PMC full text. |
| **Offline Container Submission** | **Partial / Unverified** | `Dockerfile` builds stdlib wheel offline via `--no-index`, but lacks SHA-256 base-image pin, `LICENSE`/`THIRD_PARTY_NOTICES.md`, and offline ML extras/model mounts (D-13). Docker unavailable locally. |
| **Reproducible Evaluation** | **Blocked (G-040, G-044)** | Zero signed human records in `docs/e0/signoff/`; `manifest_audit.py` fails 6 checks; no official `infNDCG` comparison on TREC CDS 2015. |
| **Licensing & IP (D-17)** | **Blocked — Legal review** | Repo currently uses `LicenseRef-Proprietary` (all rights reserved; GitHub `NOASSERTION`). Confirm compatibility with official NIH evaluation license & open-source disclosure expectations. |
| **Prize Eligibility** | **Unverified — Owner action** | Owner must confirm U.S. citizenship/permanent residency or U.S. entity status under official rules. |

## 3. Go / No-Go Verdict
**Current verdict: NO-GO for immediate final submission; strong Task 1 engineering foundation.** Prioritized path before Jan 31, 2027:
1. Review & merge (after owner approval) open PRs #61 and #62 plus this audit branch's fixes.
2. Benchmark `SegmentIndex` on the 733k PMC corpus and execute a documented full PubMed baseline run (or document scoped snapshot per official rules).
3. Wire offline MedCPT + FAISS + CrossEncoder hybrid retrieval behind an explicit CLI/API flag and run a fair ablation (BM25 vs BM25+MeSH vs Hybrid vs Hybrid+Rerank).
4. Pin Docker base image digest, bundle `LICENSE`/`THIRD_PARTY_NOTICES.md`, and verify air-gapped `--network=none` container execution.
5. Complete independent human evaluation sign-off and legal/eligibility confirmation.

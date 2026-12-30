# SPARK Independent Audit — 2026-12-30

- Base commit (`main`): `a503d59b89682bff83a91d6f5ed1a712ce8977e4`
- Audit branch: `audit/independent-2026-12-30` @ `7775655d443e`
- Evidence: GitHub Actions workflow `Audit Evidence` (probe matrix 3.12/3.13/3.14/3.15 + offline container job)
- Runner: `Linux-7.0.0-1024-azure-x86_64-with-glibc2.43`, 4 vCPU, SQLite 3.46.1
- Probe: `scripts/audit_probe.py` (stdlib only, 17 falsifiable checks)

> Status vocabulary: **Verified** (executed evidence) · **Implemented-unverified** · **Incomplete** · **Blocked** · **Not applicable**. No result below is inferred from documentation alone.

## Gate status

| Gate | Status | Evidence |
|---|---|---|
| Architecture | **Partial** | 34 modules inventoried; component→code map for core paths; PMC/Tantivy absent |
| Source code | **Partial** | Full-tree static pass + targeted review; defect register F-01…F-08 |
| Data integrity | **Verified (scope)** | INT-01/02/03 + offline import accounting; crash-injection at scale **open** |
| Retrieval | **Partial** | Lexical + segment parity verified; dense/rerank/fusion ablation **open** |
| Evaluation | **Blocked** | E0 `frozen_pending_independent_signoff`, single-operator |
| MeSH | **Implemented-unverified** | `mesh.py` present; release-scale lifecycle not re-run |
| PMC | **Not implemented** | No JATS code (F-01) |
| Evidence | **Verified** | EVID-01 unicode-exact offsets; SEC-04 capsule integrity |
| Security | **Verified (scope)** | SEC-01…SEC-04 |
| Offline | **Verified (core)** | Container `--network none`: ingest/search/doctor; DNS egress blocked |
| Performance | **Partial** | Micro-benchmarks only; full-scale **open** |
| Compatibility | **Verified** | 3.12.16 / 3.13.18 / 3.14.11 (+3.15 job) |
| Dependencies / licensing | **Blocked** | SBOM absent; proprietary licence vs challenge terms unknown |
| Competition (NIH) | **Blocked** | Official rules unavailable |
| Competitive analysis | **Blocked** | No primary-literature access this session |

## Readiness decision
**Not ready to claim NIH readiness.** SPARK's engineering core is demonstrably sound and genuinely
offline-capable, but three classes of evidence are missing: (1) independent scientific sign-off,
(2) full-scale performance and PMC capability, (3) official challenge compliance and release governance.

## Immediate next actions
1. Rotate/revoke the exposed tokens; adopt a least-privilege fine-grained token.
2. Enable branch protection with required checks; cut a tagged release with SBOM.
3. Commission independent E0 judgments; run TREC CDS/BioASQ with matched corpora.
4. Decide PMC scope; if required, implement a JATS pipeline with the same provenance discipline.
5. Promote the audit probe checks into permanent `tests/` for `segment_index`, `task_contract`, `judgment_policies`.

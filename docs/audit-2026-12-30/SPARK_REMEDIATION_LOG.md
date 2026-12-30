# SPARK Independent Audit — 2026-12-30

- Base commit (`main`): `a503d59b89682bff83a91d6f5ed1a712ce8977e4`
- Audit branch: `audit/independent-2026-12-30` @ `7775655d443e`
- Evidence: GitHub Actions workflow `Audit Evidence` (probe matrix 3.12/3.13/3.14/3.15 + offline container job)
- Runner: `Linux-7.0.0-1024-azure-x86_64-with-glibc2.43`, 4 vCPU, SQLite 3.46.1
- Probe: `scripts/audit_probe.py` (stdlib only, 17 falsifiable checks)

> Status vocabulary: **Verified** (executed evidence) · **Implemented-unverified** · **Incomplete** · **Blocked** · **Not applicable**. No result below is inferred from documentation alone.

## Product changes made by this audit
**None.** No confirmed P0/P1 product defect was found in the exercised scope, so no production code was
modified. `main` was not touched; no pull request was merged. All work is isolated on
`audit/independent-2026-12-30`.

## Audit-harness corrections (false positives eliminated before reporting)

| ID | Initial signal | Root cause | Correction |
|---|---|---|---|
| A-01 | SEC-04 "capsule accepted tampering" | `verify_capsule` **returns a report** (`issues`), it does not raise | Probe now inspects `issues`; added a **same-size** byte-flip tamper → `hash_mismatch` confirmed |
| A-02 | INT-03 `no baseline release applied yet` | Probe passed `update_starts={"26": 1}`, which classifies `n0001` as an update | Corrected to `{"26": 2}`; full delete/out-of-order/reinstate scenario now passes |
| A-03 | SEG-04 "parity broken on Arabic" | `segment_index.py:29` declares **no Arabic path**; comparison was out of scope | Parity re-scoped in-scope (30/30 identical); Arabic divergence recorded separately as AR-01 |
| A-04 | Offline job failed | Harness mounted the corpus as `in.xml`, violating the NLM filename contract | Renamed to `pubmed26n0001.xml.gz`; offline end-to-end now passes |

Each correction was re-executed in CI; the final matrix reports **17 pass / 0 fail / 0 error**.

## Deliverables added (audit branch only)
- `scripts/audit_probe.py` — 17 falsifiable checks, stdlib only, machine-readable evidence.
- `.github/workflows/audit-evidence.yml` — probe matrix + full unit-test capture + offline container proof + artefacts.
- `docs/audit-2026-12-30/*.md` — the ten audit reports.

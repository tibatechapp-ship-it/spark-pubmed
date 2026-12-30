# SPARK Independent Audit — 2026-12-30

- Base commit (`main`): `a503d59b89682bff83a91d6f5ed1a712ce8977e4`
- Audit branch: `audit/independent-2026-12-30` @ `7775655d443e`
- Evidence: GitHub Actions workflow `Audit Evidence` (probe matrix 3.12/3.13/3.14/3.15 + offline container job)
- Runner: `Linux-7.0.0-1024-azure-x86_64-with-glibc2.43`, 4 vCPU, SQLite 3.46.1
- Probe: `scripts/audit_probe.py` (stdlib only, 17 falsifiable checks)

> Status vocabulary: **Verified** (executed evidence) · **Implemented-unverified** · **Incomplete** · **Blocked** · **Not applicable**. No result below is inferred from documentation alone.

## Executive assessment

Within the scope actually exercised, SPARK's core is **sound**: ingestion, snapshot promotion,
lexical retrieval, evidence offsets, metric computation, capsule integrity and the read-only API
all behaved correctly under adversarial probes on four Python versions. **No P0/P1 product defect
was confirmed in the exercised scope.** The material gaps are *capability* and *governance* gaps,
not correctness failures.

## Verified capabilities (executed evidence)

| Check | Result |
|---|---|
| MET-01 TREC metrics vs independent implementation (40 randomised trials) | pass, max deviation 0.0 |
| MET-02 malformed runs/qrels rejected | pass (4/4 cases) |
| SEG-01 segment index build + deep validation | pass |
| SEG-02 FTS5 BM25 parity (in-scope) | pass |
| SEG-04 parity, default OR + strict AND, 30 comparisons | pass, 0 mismatches |
| SEG-03 corrupted `.npy` detected | pass |
| INT-01 repeated import accounting | pass |
| INT-02 truncated gzip rejected | pass |
| INT-03 delete / out-of-order / gated reinstatement | pass |
| EVID-01 unicode-exact evidence offsets | pass (offset 14, slice matches) |
| SEC-01 XML entity bomb refused | pass |
| SEC-02 FTS/SQL injection contained | pass |
| SEC-03 unsafe HTTP binds refused | pass |
| SEC-04 capsule tamper + path escape detected | pass |
| AR-01 Arabic capability gap recorded | pass (declared limitation) |
| PERF-01/02 benchmarks | pass |

Matrix: 17/17 pass on Python 3.12.16, 3.13.18, 3.14.11 (3.15 executed in the same workflow).

## Confirmed gaps

| ID | Severity | Finding |
|---|---|---|
| F-01 | P2 | **No PMC/JATS full-text processing exists.** `grep -rn -i jats src/` returns nothing; only PMCID normalisation (`ingest.py:149`). The project title claims PMC evidence retrieval. |
| F-02 | P2 | **Tantivy is not a retrieval adapter.** Present only in `scripts/bench_tantivy.py` and `doctor.py` detection; no `src/spark` adapter, no extra in `pyproject.toml`. |
| F-03 | P2 | **Segment index excludes the Arabic path, MeSH expansion and meta filters** (`segment_index.py:29`). AR-01 measured ordering divergence and set overlap 24/25, 25/25, 23/25 on Arabic queries. Any engine switch must preserve the FTS5 Arabic shadow path. |
| F-04 | P1 | **E0 is not independently signed off**: `docs/e0/freeze-manifest.json` status `frozen_pending_independent_signoff`; all three reviewers are "agent-operator (single-operator)"; 50 queries / 96 pooled records. No general retrieval-quality claim is defensible yet. |
| F-05 | P2 | **Large modules without direct test imports**: `segment_index` (1244 LOC), `task_contract` (185), `judgment_policies` (170). |
| F-06 | P2 | **No tags, no releases, no branch protection** on `main` (API: `/tags`=[], `/releases`=[], `/branches/main/protection`=404). |
| F-07 | P3 | `LICENSE` is now proprietary all-rights-reserved (#54). Interaction with challenge/deployment terms is **Blocked** pending official rules. |
| F-08 | P3 | `SegmentIndex` class docstring says "exact FTS5 BM25 parity" without the module-level scope qualifier; risks over-claiming. |

## Inventory

274 tracked files · 34 source modules · 10,386 LOC `src` · 51 test files · 11,205 LOC tests · 583 test functions.

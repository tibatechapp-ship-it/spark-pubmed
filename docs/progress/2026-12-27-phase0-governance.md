# Phase 0 governance execution — 2026-12-27

Executed via the GitHub API with owner authorization. Evidence-first record;
nothing below is claimed beyond the recorded API results.

## Merged recovery and audit work
- PR #23 (recovered audit-v3 artifacts, ADRs 0001–0003, FTS5/Tantivy scale
  benchmarks, full-judged TREC CDS evidence) squash-merged as `8dd5d07a`.
- PR #15 (engineering audit docs v3 refresh) converted from draft and
  squash-merged as `e0264a53`.

## Repository hygiene
- Description and topics set; wiki disabled; delete-branch-on-merge enabled.
- 18 fully-merged branches deleted (compare status behind/identical, plus the
  two squash-merged PR heads).
- Branches retained with unmerged commits (review required, do not auto-delete):
  `audit/spark-comprehensive-engineering-review-2026-12-26` (16 ahead; likely
  superseded by v3), `feat/e1-hardening-and-pubmed-search` (3 ahead; likely
  superseded by merged PubMed-search line), `railway/fix-deploy-bbc40c` (1),
  `research/competitive-landscape-2026-12-26` (1).

## Security posture
- Dependabot alerts: enabled (HTTP 204). Automated security fixes: enabled (204).
- Plan constraints (GitHub Free, private repo): branch protection HTTP 403,
  rulesets HTTP 403, secret scanning HTTP 422 ("not available for this
  repository"). Compensating controls: pinned gitleaks CI job (PR on
  `ci/secret-scan`); upgrade to Pro or make the repo public to enable native
  protection/scanning.
- A classic PAT with admin scope was exposed in a chat session; owner instructed
  fixes first and committed to rotating it immediately after. Rotation remains
  an open owner action; treat the token as compromised until revoked.

## Gap register re-verification (current main)
- RESOLVED: G-032 (all-empty guard present, `update_coordinator.py` L279–L319),
  G-035 (`spark update` CLI wired to `run_ingestion`).
- PARTIAL: G-040 (e0-v1 populated/frozen pending independent sign-off),
  G-041 (versioned atomic MeSH replacement shipped; qualifiers/SCR open),
  G-044 (pilot measured; full corpus unmeasured), G-057 (E1/E4 opt-in shipped;
  default adoption proposed in ADR-0004).
- Confirmed still OPEN: G-033 (invalid records dropped without a rejection
  ledger, `iter_pubmed_events` yields only non-None records).

## Verification constraint
The execution sandbox runs Python 3.10 (< required 3.12) and is ephemeral;
local suite execution was not possible. CI on GitHub runners (3.12–3.15
matrix + optional adapters + container) is the verification gate for every
change pushed today.

# SPARK Independent Audit — 2026-12-30

- Base commit (`main`): `a503d59b89682bff83a91d6f5ed1a712ce8977e4`
- Audit branch: `audit/independent-2026-12-30` @ `7775655d443e`
- Evidence: GitHub Actions workflow `Audit Evidence` (probe matrix 3.12/3.13/3.14/3.15 + offline container job)
- Runner: `Linux-7.0.0-1024-azure-x86_64-with-glibc2.43`, 4 vCPU, SQLite 3.46.1
- Probe: `scripts/audit_probe.py` (stdlib only, 17 falsifiable checks)

> Status vocabulary: **Verified** (executed evidence) · **Implemented-unverified** · **Incomplete** · **Blocked** · **Not applicable**. No result below is inferred from documentation alone.

## Method

Full-tree static inspection at `a503d59b89682bff83a91d6f5ed1a712ce8977e4` plus executed probes. Findings below carry file references;
probe mis-classifications are recorded in the remediation log rather than reported as product defects.

## Findings

### F-03 — Segment index scope boundary (P2, integration risk)
- **File**: `src/spark/segment_index.py:29` (module docstring), `src/spark/retrieval.py:268-273` (Arabic branch).
- **Explanation**: FTS5 routes Arabic queries through a normalised shadow index (`ingest.py:398 _sync_arabic_fts`);
  the segment index implements the ranking core only.
- **Reproduction**: `python scripts/audit_probe.py` → AR-01.
- **Expected/Actual**: expected identical rankings only in-scope; actual divergence on Arabic — consistent with the declared boundary.
- **Correction proposed**: keep FTS5 as the Arabic authority; add an explicit guard/adapter refusal if the segment engine is selected for Arabic, MeSH-expanded or filtered queries. **Not applied** (would be a speculative architectural change).

### F-08 — Unscoped parity claim (P3, documentation)
- **File**: `src/spark/segment_index.py` class `SegmentIndex` docstring.
- **Correction proposed**: qualify the class docstring with "ranking core (non-Arabic, unfiltered)".

### F-05 — Test-import coverage gaps (P2)
- `segment_index`, `task_contract`, `judgment_policies` are never imported by `tests/`.
- The audit probe now exercises `segment_index` build/validate/search/parity/corruption; equivalent permanent tests should be added to `tests/`.

## Areas reviewed and found correct (executed evidence)
- Metric arithmetic (`eval_harness.evaluate_trec_run`): strict query-set equality, duplicate-docno refusal, graded nDCG with `log2(rank+1)` discount — matches an independent implementation to <1e-9.
- Evidence offsets are **character-exact on Arabic + emoji text** (EVID-01).
- Capsule verifier reports `hash_mismatch` for same-size tampering, `size_mismatch` for resized content, `path_escape` for out-of-folder references, and opens nothing when escaping.
- API refuses non-loopback binds without explicit opt-in **and** token.

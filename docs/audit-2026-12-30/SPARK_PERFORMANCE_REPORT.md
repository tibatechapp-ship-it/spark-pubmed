# SPARK Independent Audit — 2026-12-30

- Base commit (`main`): `a503d59b89682bff83a91d6f5ed1a712ce8977e4`
- Audit branch: `audit/independent-2026-12-30` @ `7775655d443e`
- Evidence: GitHub Actions workflow `Audit Evidence` (probe matrix 3.12/3.13/3.14/3.15 + offline container job)
- Runner: `Linux-7.0.0-1024-azure-x86_64-with-glibc2.43`, 4 vCPU, SQLite 3.46.1
- Probe: `scripts/audit_probe.py` (stdlib only, 17 falsifiable checks)

> Status vocabulary: **Verified** (executed evidence) · **Implemented-unverified** · **Incomplete** · **Blocked** · **Not applicable**. No result below is inferred from documentation alone.

## Environment (measured, not assumed)
`Linux-7.0.0-1024-azure-x86_64-with-glibc2.43` · 4 vCPU · Python 3.12.16 · SQLite 3.46.1 · GitHub Actions `ubuntu-latest`.

## Measurements

| Workload | Result |
|---|---|
| PERF-01: 400 synthetic docs | ingest 0.07s → **5747.4 docs/s**, DB 516096 B |
| PERF-01 query latency | p50 1.108 ms · p95 1.259 ms |
| PERF-02: 2000 docs (mixed EN/AR) | ingest 0.213s → **9391.9 docs/s**, DB 2072576 B (1036.3 B/doc) |
| PERF-02 query latency | p50 3.57 ms · p95 3.754 ms |

## Interpretation and limits
These are **micro-benchmarks on synthetic corpora**. Extrapolating 9391.9 docs/s to the
~38M-record PubMed baseline would be unjustified: real records are larger, MeSH/Arabic shadow indexing
adds work, and snapshot promotion plus validation dominate at scale. **Full-scale feasibility remains unproven.**

## Required next measurements
Import of ≥1 real baseline file; index size and RAM at 1M+ records; cold vs warm latency; concurrent
query throughput; update and recovery timing; FTS5 vs Tantivy under identical hardware and corpus.

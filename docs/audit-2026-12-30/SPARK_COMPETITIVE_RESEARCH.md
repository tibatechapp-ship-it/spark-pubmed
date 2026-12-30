# SPARK Independent Audit — 2026-12-30

- Base commit (`main`): `a503d59b89682bff83a91d6f5ed1a712ce8977e4`
- Audit branch: `audit/independent-2026-12-30` @ `7775655d443e`
- Evidence: GitHub Actions workflow `Audit Evidence` (probe matrix 3.12/3.13/3.14/3.15 + offline container job)
- Runner: `Linux-7.0.0-1024-azure-x86_64-with-glibc2.43`, 4 vCPU, SQLite 3.46.1
- Probe: `scripts/audit_probe.py` (stdlib only, 17 falsifiable checks)

> Status vocabulary: **Verified** (executed evidence) · **Implemented-unverified** · **Incomplete** · **Blocked** · **Not applicable**. No result below is inferred from documentation alone.

## Status: **Blocked** (no live literature access in this session)

The mission forbids fabricated comparisons. This session had repository/CI access but no verified
access to primary publications, so **no comparative claim is made** about BioASQ systems, TREC CDS
entries, OpenScholar, Elicit, Semantic Scholar, PaperQA2, ASReview or Europe PMC.

## What can be stated from code inspection only
- SPARK's differentiators are **provenance and reproducibility engineering**: content-addressed run
  capsules with tamper/escape detection, immutable snapshot generations with a validation gate,
  byte-preserving XML hardening, and a stdlib-only core that runs with networking disabled (all verified here).
- SPARK currently **lacks** dense/semantic verification at scale, cross-encoder ablation evidence,
  PMC full-text support and an independently signed-off benchmark — the areas where established
  systems are typically strongest.

## Evidence still required
Primary papers and official documentation for each comparator; identical corpora/qrels/cutoffs;
a frozen SPARK run capsule per comparison; independent judgment sign-off.

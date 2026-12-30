# SPARK Independent Audit — 2026-12-30

- Base commit (`main`): `a503d59b89682bff83a91d6f5ed1a712ce8977e4`
- Audit branch: `audit/independent-2026-12-30` @ `7775655d443e`
- Evidence: GitHub Actions workflow `Audit Evidence` (probe matrix 3.12/3.13/3.14/3.15 + offline container job)
- Runner: `Linux-7.0.0-1024-azure-x86_64-with-glibc2.43`, 4 vCPU, SQLite 3.46.1
- Probe: `scripts/audit_probe.py` (stdlib only, 17 falsifiable checks)

> Status vocabulary: **Verified** (executed evidence) · **Implemented-unverified** · **Incomplete** · **Blocked** · **Not applicable**. No result below is inferred from documentation alone.

## What is implemented (code-verified)

| Stage | Implementation | Status |
|---|---|---|
| Lexical BM25 | SQLite FTS5 `bm25()` (`retrieval.py`) | Verified |
| Arabic normalisation | shadow FTS (`ingest.py:398`), query branch (`retrieval.py:268`) | Verified (behavioural divergence recorded, AR-01) |
| Segment/mmap engine | `segment_index.py` (stdlib NPY + mmap, BM25 k1=1.2 b=0.75) | Verified in-scope; excludes Arabic/MeSH/filters |
| MeSH expansion | `mesh.py` | Implemented; release-scale validation not re-run |
| Dense vector | optional FAISS adapter (`vector_index.py`) | Implemented-unverified (extra not installed in the audit env) |
| Rerank | optional cross-encoder (`rerank.py`, `trust_remote_code=False`) | Implemented-unverified |
| Fusion | weighted RRF (`retrieval.py`) | Implemented; ablation **not run** |
| Tantivy | benchmark script only | **Incomplete** (F-02) |
| MedCPT | absent | **Not implemented** |

## Metric correctness — Verified
MET-01 compared `evaluate_trec_run` against an independently written scorer over 40 randomised
graded-qrels trials: maximum absolute deviation **0.0**.
MET-02 confirmed refusal of missing queries, duplicate docnos, empty qrels and no-positive-grade queries.

## Scientific validity — Blocked
E0 remains `frozen_pending_independent_signoff` with single-operator judgments (50 queries, 96 pooled
records). **No headline quality claim is defensible.** A prior internal pilot reported MRR@10 0.04→0.463;
that figure is *not* re-verified here and must not be presented as an independent result.

## Required experiments (not yet run)
1. Full ablation: lexical → +MeSH → +dense → +RRF → +rerank on one frozen corpus/qrels.
2. TREC CDS 2015/2016 and BioASQ with identical document collections and cutoffs.
3. Zero-result rate, duplicate-result rate and ranking stability under index rebuilds.
